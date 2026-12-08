// Real signed attachment and candidate-state continuation; no public chain admission.
use super::*;
use ae_codec::sophia::SophiaCode;
use ae_state::{
    accounts::Account,
    calls::call_id,
    contracts::{Nonce, contract_id},
};

const FIXTURE: &str = include_str!("../../../tests/fixtures/erlang_ceres_ga_attach_aevm.json");
const DIGEST: &str = "90d4ecea403c757a7ee07550b52f62201beace4f25582e029b6a8097279e81bd";

fn seed_basic(db: &Database, fixture: &J) {
    let row = &fixture["rows"][0];
    let mut trees: Trees = Trees {
        accounts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        contracts: ae_state::contracts::Contracts::new(Default::default()),
        names: Default::default(),
        oracles: Default::default(),
    };
    for spec in fixture["basic_accounts"].as_array().unwrap() {
        let key = ae_crypto::Ed25519SecretKey::from_seed(
            &bytes(&spec["signing_seed"]).try_into().unwrap(),
        )
        .public_key();
        let mut account = Account::new(key, number(&spec["balance"]));
        account.set_nonce(number(&spec["nonce"]));
        assert!(account.authorization().is_none());
        trees.accounts.enter(&account).unwrap();
    }
    let signer = ae_crypto::Ed25519SecretKey::from_seed(
        &bytes(&fixture["fixture_signing_seed"]).try_into().unwrap(),
    )
    .public_key();
    trees
        .accounts
        .enter(&Account::new(
            signer,
            number(&fixture["fixture_signing_balance"]),
        ))
        .unwrap();
    assert_eq!(entries(trees.accounts.tree()).len(), 4);
    for (name, tree) in collections(&trees) {
        if name != "accounts" {
            assert!(entries(tree).is_empty());
        }
    }
    verify(&trees, row);
    let mut nodes = BTreeMap::new();
    for (_, tree) in collections(&trees) {
        add_nodes(&mut nodes, tree.store().nodes());
    }
    write(
        db,
        hash(&row["hash"]),
        repo::Record {
            roots: Roots::of(&trees),
            difficulty: number(&row["cumulative_work"]),
            fees: 0.into(),
            fraud: false,
            fork: genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
        },
        nodes,
    );
}

fn verify_stored(db: &Database, rows: &[J]) {
    let view = db.view().unwrap();
    assert_eq!(
        view.status().tip,
        None,
        "synthetic candidate test never admits a chain"
    );
    for row in rows {
        let id = hash(&row["hash"]);
        let record = read_record(db, id);
        assert_eq!(record.fees, number(&row["fees"]));
        assert_eq!(record.difficulty, number(&row["cumulative_work"]));
        assert!(!record.fraud);
        assert_eq!(
            record.fork,
            genesis::header(Network::Mainnet).unwrap().hash().unwrap()
        );
        let trees = record.roots.load(view.source().clone()).unwrap();
        verify(&trees, row);
        receipts(&trees, row);
    }
}

fn reopen(db: Arc<Database>, directory: &Temp, identity: &Identity, rows: &[J]) -> Arc<Database> {
    let weak = Arc::downgrade(&db);
    drop(db);
    assert!(
        weak.upgrade().is_none(),
        "all database/snapshot owners must drop"
    );
    let db = Arc::new(Database::open(&directory.0, identity.clone()).unwrap());
    verify_stored(&db, rows);
    db
}

fn verify<S: NodeReader>(trees: &Trees<S, S>, row: &J) {
    // Both primary and expiry-cache roots come from the actual loaded/executed trees.
    assert_eq!(Roots::of(trees), roots(row));
    assert_eq!(trees.roots().hash(), hash(&row["state"]));
    assert_eq!(
        block(row).header().common().state_hash,
        trees.roots().hash().0
    );
    for (name, tree) in collections(trees) {
        assert_eq!(
            entries(tree),
            pairs(&row["trees"][name]),
            "{} {name}",
            row["phase"]
        );
    }
    let observation = &row["ga_observation"];
    let ga = trees
        .accounts
        .lookup(AccountPublicKey(hash(&observation["ga_account"]).0))
        .unwrap()
        .unwrap();
    assert_eq!(ga.nonce(), &number(&observation["ga_nonce"]));
    assert_eq!(ga.balance(), &number(&observation["ga_balance"]));
    let contract = hash(&observation["contract"]).0;
    let recipient = trees
        .accounts
        .lookup(AccountPublicKey(hash(&observation["recipient"]).0))
        .unwrap()
        .unwrap();
    assert_eq!(
        recipient.balance(),
        &number(&observation["recipient_balance"])
    );
    if observation["account_type"] == "basic" {
        assert!(ga.authorization().is_none());
        assert!(observation["stored_word"].is_null());
        assert!(entries(trees.contracts.tree()).is_empty());
        return;
    }
    assert_eq!(observation["account_type"], "generalized");
    assert_eq!(ga.authorization().unwrap().contract.value, contract);
    let (loaded, _) = trees
        .contracts
        .lookup_with_code(contract, Default::default())
        .unwrap()
        .unwrap();
    assert_eq!(
        (loaded.contract.version.vm, loaded.contract.version.abi),
        (6, 1)
    );
    let store = loaded.store.unwrap().contents().unwrap();
    assert_eq!(
        store.get(&vec![0]).unwrap(),
        &bytes(&observation["stored_word"])
    );
}

fn receipts<S: NodeReader>(trees: &Trees<S, S>, row: &J) {
    let Block::Micro(micro) = block(row) else {
        assert!(row["transactions"].as_array().unwrap().is_empty());
        assert!(row["auth_receipts"].as_array().unwrap().is_empty());
        assert!(row["attach_receipts"].as_array().unwrap().is_empty());
        assert!(entries(trees.calls.tree()).is_empty());
        return;
    };
    assert_eq!(micro.transactions.len(), 1);
    if matches!(
        micro.transactions[0].transaction().leaf(),
        TransactionLeaf::GaAttach(_)
    ) {
        attach_receipt(trees, row);
        return;
    }
    assert!(row["attach_receipts"].as_array().unwrap().is_empty());
    assert_eq!(micro.transactions.len(), 1);
    assert_eq!(row["transactions"].as_array().unwrap().len(), 1);
    assert_eq!(row["auth_receipts"].as_array().unwrap().len(), 1);
    let signed = &micro.transactions[0];
    let tx = signed.transaction();
    let expected = &row["transactions"][0];
    assert!(signed.signatures().is_empty());
    assert_eq!(signed.encode(), bytes(&expected["signed"]));
    assert_eq!(signed.hash(), hash(&expected["transaction_hash"]));
    assert_eq!(tx.encode(), bytes(&expected["unsigned"]));
    assert_eq!(
        ae_codec::object::decode_envelope(&tx.encode())
            .unwrap()
            .version,
        number(&expected["version"])
    );
    assert_eq!(tx.layers().len(), 1);
    let layer = tx.view().layer().unwrap();
    assert!(layer.inner_signatures().is_empty());
    let Wrapper::GaMeta(meta) = layer.wrapper() else {
        panic!("GA meta")
    };
    assert_eq!(meta.abi_version, 1.into());
    assert_eq!(meta.gas, 100_000.into());
    assert_eq!(meta.fee, number(&expected["fee"]));
    assert_eq!(meta.gas_price, number(&expected["gas_price"]));
    assert!(meta.ttl.is_none());
    assert_eq!(meta.auth_data, bytes(&expected["auth_data"]));
    assert_eq!(meta.auth_id(), hash(&expected["auth_id"]));
    let inner = tx.view().inner().unwrap();
    assert!(inner.layers().is_empty());
    assert_eq!(inner.encode(), bytes(&expected["inner_unsigned"]));
    assert!(matches!(inner.leaf(), TransactionLeaf::Spend(_)));
    let mut network_bytes = b"ae_mainnet".to_vec();
    network_bytes.extend_from_slice(&inner.encode());
    let pre_hash = blake2b_256(&network_bytes);
    let fee = meta.fee.as_bytes();
    let price = meta.gas_price.as_bytes();
    let envelope = rlp::encode(&Rlp::List(vec![
        Rlp::Bytes(&[3, 42]),
        Rlp::Bytes(&[1]),
        Rlp::Bytes(fee),
        Rlp::Bytes(price),
        Rlp::Bytes(&pre_hash.0),
    ]));
    assert_eq!(meta.serialize_auth_data(&network_bytes), envelope);
    let protocol = NetworkProfile::mainnet().scheduled_protocol_at(micro.header.common.height);
    let auth_hash = if protocol < ae_protocol::Protocol::Ceres {
        pre_hash
    } else {
        blake2b_256(&envelope)
    };
    assert_eq!(
        tx.view()
            .auth_hash(protocol, &NetworkProfile::mainnet())
            .unwrap(),
        auth_hash
    );
    assert_eq!(auth_hash, hash(&row["ga_observation"]["stored_word"]));

    let expected = &row["auth_receipts"][0];
    let public = &expected["public"];
    assert_eq!(signed.encode(), bytes(&expected["signed"]));
    assert_eq!(signed.hash(), hash(&expected["transaction_hash"]));
    assert_eq!(meta.auth_id(), hash(&expected["auth_id"]));
    assert_eq!(meta.account.0, hash(&expected["ga_account"]).0);
    let contract = hash(&expected["resolved_contract"]).0;
    let id = ga_call_id(meta.auth_id().0, contract);
    assert_eq!(id, hash(&expected["call_id"]));
    assert_eq!(hash(&expected["call_tree_prefix"]).0, meta.account.0);
    let call = trees.calls.lookup(&meta.account.0, id.0).unwrap().unwrap();
    assert!(trees.calls.lookup(&contract, id.0).unwrap().is_none());
    assert_eq!(call.serialize().unwrap(), bytes(&expected["encoded"]));
    assert_eq!(call.id, id.0);
    assert_eq!(call.caller.value, meta.account.0);
    assert_eq!(
        call.caller.value.as_slice(),
        api::decode_as(
            ApiType::AccountPubkey,
            public["caller_id"].as_str().unwrap()
        )
        .unwrap()
    );
    assert_eq!(call.contract, contract);
    assert_eq!(
        call.contract.as_slice(),
        api::decode_as(
            ApiType::ContractPubkey,
            public["contract_id"].as_str().unwrap()
        )
        .unwrap()
    );
    assert!(call.call_target.is_none());
    assert_eq!(call.nonce, number(&public["caller_nonce"]));
    assert_eq!(call.height, number(&public["height"]));
    assert_eq!(call.gas_price, number(&public["gas_price"]));
    assert_eq!(call.gas_used, number(&public["gas_used"]));
    assert_eq!(call.gas_used, 845.into());
    assert_eq!(call.return_type, ReturnType::Ok);
    assert_eq!(
        call.return_value,
        api::decode_as(
            ApiType::ContractBytearray,
            public["return_value"].as_str().unwrap()
        )
        .unwrap()
    );
    assert_eq!(call.return_value, [vec![0; 31], vec![1]].concat());
    assert!(call.log.is_empty());
    assert!(public["log"].as_array().unwrap().is_empty());
    assert_eq!(expected["inner_succeeded"], true);
    assert_eq!(
        transactions::accounting::used_gas(
            tx.view(),
            &micro.header.common.height.into(),
            protocol,
            trees
        )
        .unwrap(),
        integer(&number(&expected["used_gas"]))
    );
    assert_eq!(
        transactions::accounting::deep_fee(tx.view(), trees).unwrap(),
        integer(&number(&expected["deep_fee"]))
    );
    let (loaded, code) = trees
        .contracts
        .lookup_with_code(contract, Default::default())
        .unwrap()
        .unwrap();
    let expected = &expected["contract"];
    assert_eq!(
        loaded.contract.serialize().unwrap(),
        bytes(&expected["encoded"])
    );
    assert_eq!(code, bytes(&expected["code"]));
    assert_eq!(
        loaded
            .store
            .unwrap()
            .contents()
            .unwrap()
            .into_iter()
            .collect::<Vec<_>>(),
        pairs(&expected["store"])
    );
    assert_eq!(expected["auth_word"], row["ga_observation"]["stored_word"]);
}

fn attach_receipt<S: NodeReader>(trees: &Trees<S, S>, row: &J) {
    let Block::Micro(micro) = block(row) else {
        panic!("attachment micro");
    };
    assert_eq!(micro.transactions.len(), 1);
    assert_eq!(row["transactions"].as_array().unwrap().len(), 1);
    assert!(row["auth_receipts"].as_array().unwrap().is_empty());
    assert_eq!(row["attach_receipts"].as_array().unwrap().len(), 1);
    let signed = &micro.transactions[0];
    let tx = signed.transaction();
    let TransactionLeaf::GaAttach(attach) = tx.leaf() else {
        panic!("real attachment");
    };
    assert!(tx.layers().is_empty());
    let expected = &row["transactions"][0];
    assert_eq!(expected["kind"], "aega_attach_tx");
    assert_eq!(signed.encode(), bytes(&expected["signed"]));
    assert_eq!(signed.hash(), hash(&expected["transaction_hash"]));
    assert_eq!(tx.encode(), bytes(&expected["unsigned"]));
    assert_eq!(
        ae_codec::object::decode_envelope(&tx.encode())
            .unwrap()
            .version,
        number(&expected["version"])
    );
    assert_eq!(signed.signatures().len(), 1);
    let mut payload = b"ae_mainnet".to_vec();
    payload.extend_from_slice(&tx.encode());
    assert!(ae_crypto::verify_ed25519(
        &attach.owner(),
        &payload,
        &signed.signatures()[0]
    ));
    assert_eq!(attach.owner().0, hash(&expected["owner"]).0);
    assert_eq!(attach.nonce(), &number(&expected["nonce"]));
    assert_eq!(attach.nonce(), &6.into());
    assert!(attach.valid_at_protocol(ae_protocol::Protocol::Iris));
    assert!(!attach.valid_at_protocol(ae_protocol::Protocol::Ceres));
    assert_eq!((attach.version().vm, attach.version().abi), (6, 1));
    assert_eq!(attach.auth_fun(), bytes(&expected["auth_fun"]));
    assert_eq!(attach.code(), bytes(&expected["code"]));
    assert_eq!(attach.call_data(), bytes(&expected["call_data"]));
    assert_eq!(attach.fee(), &number(&expected["fee"]));
    assert_eq!(attach.gas_price(), &number(&expected["gas_price"]));
    assert_eq!(attach.gas(), &100_000.into());
    assert_eq!(attach.ttl(), &0.into());
    let contract = contract_id(attach.owner(), Nonce::Number(attach.nonce())).0;
    assert_eq!(contract, hash(&expected["contract"]).0);
    let expected = &row["attach_receipts"][0];
    assert_eq!(expected["ga_account"], row["ga_observation"]["ga_account"]);
    assert_eq!(signed.hash(), hash(&expected["transaction_hash"]));
    assert_eq!(signed.encode(), bytes(&expected["signed"]));
    assert_eq!(attach.code(), bytes(&expected["input_code"]));
    assert_eq!(attach.auth_fun(), bytes(&expected["auth_fun"]));
    assert_eq!(attach.nonce(), &number(&expected["nonce"]));
    let id = call_id(attach.owner().0, attach.nonce(), contract);
    assert_eq!(id, hash(&expected["call_id"]));
    assert_eq!(contract, hash(&expected["call_tree_prefix"]).0);
    assert_eq!(contract, hash(&expected["resolved_contract"]).0);
    let call = trees.calls.lookup(&contract, id.0).unwrap().unwrap();
    assert!(
        trees
            .calls
            .lookup(&attach.owner().0, id.0)
            .unwrap()
            .is_none()
    );
    assert_eq!(call.serialize().unwrap(), bytes(&expected["encoded"]));
    assert_eq!(call.id, id.0);
    assert_eq!(call.caller.value, attach.owner().0);
    assert_eq!(call.contract, contract);
    assert!(call.call_target.is_none());
    let public = &expected["public"];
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
    assert_eq!(call.nonce, number(&public["caller_nonce"]));
    assert_eq!(call.height, number(&public["height"]));
    assert_eq!(call.gas_price, number(&public["gas_price"]));
    assert_eq!(call.gas_used, number(&public["gas_used"]));
    assert_eq!(call.gas_used, number(&expected["gas_used"]));
    assert_eq!(call.gas_used, 74.into());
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
    assert!(call.return_value.is_empty());
    assert!(call.log.is_empty());
    assert!(public["log"].as_array().unwrap().is_empty());
    assert_eq!(
        transactions::accounting::used_gas(
            tx.view(),
            &micro.header.common.height.into(),
            ae_protocol::Protocol::Iris,
            trees
        )
        .unwrap(),
        integer(&number(&expected["used_gas"]))
    );
    assert_eq!(
        transactions::accounting::deep_fee(tx.view(), trees).unwrap(),
        integer(&number(&expected["deep_fee"]))
    );
    let account = trees.accounts.lookup(attach.owner()).unwrap().unwrap();
    let auth = account.authorization().unwrap();
    assert_eq!(auth.contract.value, contract);
    assert_eq!(auth.function, attach.auth_fun());
    let (loaded, code) = trees
        .contracts
        .lookup_with_code(contract, Default::default())
        .unwrap()
        .unwrap();
    let expected = &expected["contract"];
    assert_eq!(
        loaded.contract.serialize().unwrap(),
        bytes(&expected["encoded"])
    );
    assert_eq!(code, bytes(&expected["code"]));
    assert_eq!(
        (loaded.contract.version.vm, loaded.contract.version.abi),
        (6, 1)
    );
    let input = SophiaCode::decode(attach.code()).unwrap();
    let mut stripped = input.clone();
    assert_eq!(
        stripped
            .type_info
            .iter()
            .filter(|f| f.name == b"init")
            .count(),
        1
    );
    stripped.type_info.retain(|f| f.name != b"init");
    assert_eq!(stripped.encode().unwrap(), code);
    assert_eq!(stripped.type_info.len(), 1);
    assert_eq!(stripped.type_info[0].hash, attach.auth_fun());
    assert_eq!(stripped.byte_code, input.byte_code);
    let store = loaded.store.unwrap().contents().unwrap();
    assert_eq!(
        store.into_iter().collect::<Vec<_>>(),
        pairs(&expected["store"])
    );
    assert_eq!(expected["auth_word"], row["ga_observation"]["stored_word"]);
}

fn event(event: &transactions::batch::Event) -> J {
    let transaction_type = match event.transaction_type {
        TransactionKind::Spend => "spend_tx",
        TransactionKind::GaAttach => "ga_attach_tx",
        other => panic!("unexpected transaction {other:?}"),
    };
    let (kind, account, to, amount, info) = match &event.value {
        transactions::Event::Primitive(ae_execution::Event::ContractDelta {
            account,
            amount,
            debit,
            info,
        })
        | transactions::Event::Contract(ae_execution::contracts::Event::Delta {
            account,
            amount,
            debit,
            info,
        }) => (
            "delta",
            *account,
            None,
            if *debit {
                -integer(amount)
            } else {
                integer(amount)
            },
            *info,
        ),
        transactions::Event::Primitive(ae_execution::Event::FeeDebit { account, amount }) => {
            ("delta", *account, None, -integer(amount), "Chain.fee")
        }
        transactions::Event::Primitive(ae_execution::Event::Spend { from, to, amount }) => {
            ("spend", *from, Some(*to), integer(amount), "Spend.amount")
        }
        other => panic!("unexpected GA event {other:?}"),
    };
    let mut value = json!({"kind":kind, "amount":amount.to_string(), "info":info,
        "transaction_type":transaction_type, "transaction_hash":hex::encode(event.transaction_hash.0)});
    if let Some(to) = to {
        value["from"] = hex::encode(account.0).into();
        value["to"] = hex::encode(to.0).into();
    } else {
        value["account"] = hex::encode(account.0).into();
    }
    value
}

fn transition(
    db: &Database,
    previous: &J,
    row: &J,
    rewards: &rewards::History,
    history: Arc<chain_history::Snapshot>,
) -> repo::Record {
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
        Header::Micro(micro) => rewards[&Hash256(micro.common.previous_key_hash)]
            .header
            .clone(),
    };
    check_history(&history, &previous_key);
    let mut recent: Vec<_> = rewards.values().map(|r| r.header.clone()).collect();
    recent.sort_by_key(|k| k.common.height);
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
    let rules = rules();
    assert_eq!(rules.reward_delay, 180);
    let contract = hash(&row["ga_observation"]["contract"]).0;
    let old_contract = trees
        .contracts
        .lookup_with_code(contract, Default::default())
        .unwrap()
        .map(|(loaded, code)| (loaded.store.unwrap().contents().unwrap(), code));
    let ga = AccountPublicKey(hash(&row["ga_observation"]["ga_account"]).0);
    let recipient = AccountPublicKey(hash(&row["ga_observation"]["recipient"]).0);
    let before_balance = trees
        .accounts
        .lookup(ga)
        .unwrap()
        .unwrap()
        .balance()
        .clone();
    let before_recipient = trees
        .accounts
        .lookup(recipient)
        .unwrap()
        .unwrap()
        .balance()
        .clone();
    let fees = configured(history, |config| match &current {
        Block::Key(header) => {
            let prepared = key::prepare(&trees, header, &parent, rewards, config, &rules).unwrap();
            let gas = key::gas_fees(&trees.calls, rules.max_calls).unwrap();
            assert_eq!(integer(prepared.fees()), &parent.fees + integer(&gas));
            let next = prepared.trees();
            assert!(entries(next.calls.tree()).is_empty());
            assert_eq!(
                entries(next.contracts.tree()),
                entries(trees.contracts.tree())
            );
            assert!(row["events"].as_array().unwrap().is_empty());
            for (account, amount) in &prepared.reward().unwrap().beneficiaries {
                let before = trees
                    .accounts
                    .lookup(*account)
                    .unwrap()
                    .map_or(0.into(), |a| a.balance().clone());
                let after = next
                    .accounts
                    .lookup(*account)
                    .unwrap()
                    .map_or(0.into(), |a| a.balance().clone());
                assert_eq!(after, before.add(amount));
            }
            let fees = prepared.fees().clone();
            trees = prepared.into_trees();
            fees
        }
        Block::Micro(micro) => {
            let result =
                execution::pow_micro(micro, &mut trees, &parent, config, &rules.admission).unwrap();
            assert!(!result.reported_fraud());
            assert_eq!(result.hash(), current.hash().unwrap());
            assert_eq!(result.fees(), &integer(&number(&row["fees"])));
            assert_eq!(
                result.events().iter().map(event).collect::<Vec<_>>(),
                *row["events"].as_array().unwrap()
            );
            let attached = matches!(
                micro.transactions[0].transaction().leaf(),
                TransactionLeaf::GaAttach(_)
            );
            assert_eq!(result.events().len(), if attached { 2 } else { 4 });
            let receipt = if attached {
                &row["attach_receipts"][0]
            } else {
                &row["auth_receipts"][0]
            };
            let vm_gas = number(&receipt["public"]["gas_used"]);
            let fee = number(&receipt["deep_fee"]);
            let expected_debit = fee.add(&vm_gas.mul_u64(1_000_000)).add(&if attached {
                0.into()
            } else {
                7.into()
            });
            let after = trees.accounts.lookup(ga).unwrap().unwrap();
            assert_eq!(
                integer(&before_balance) - integer(after.balance()),
                integer(&expected_debit)
            );
            assert_eq!(
                trees.accounts.lookup(recipient).unwrap().unwrap().balance(),
                &before_recipient.add(&if attached { 0.into() } else { 7.into() })
            );
            Unsigned::from_field_bytes(&result.fees().to_bytes_be().1).unwrap()
        }
    });
    let (loaded, code) = trees
        .contracts
        .lookup_with_code(contract, Default::default())
        .unwrap()
        .unwrap();
    let new_store = loaded.store.unwrap().contents().unwrap();
    if let Some((old_store, old_code)) = old_contract {
        assert_eq!(code, old_code);
        if matches!(current, Block::Micro(_)) {
            assert_ne!(new_store, old_store);
        } else {
            assert_eq!(new_store, old_store);
        }
    } else {
        assert_eq!(row["phase"], "ga_attach");
        assert_eq!(
            new_store.get(&vec![0]).unwrap(),
            &[vec![0; 31], vec![7]].concat()
        );
    }
    verify(&trees, row);
    receipts(&trees, row);
    let work = match &current {
        Block::Key(k) => old.difficulty.add(&Target(k.target).difficulty().unwrap()),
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
    record
}

#[test]
fn real_attach_reopens_and_mutable_authorization_continues_across_ceres() {
    assert_eq!(hex::encode(blake2b_256(FIXTURE.as_bytes()).0), DIGEST);
    let fixture: J = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(fixture["schema"], "ceres-ga-attach-aevm-v1");
    assert_eq!(fixture["scope"]["ga_attach_executed"], true);
    assert_eq!(fixture["scope"]["synthetic_state_and_headers"], true);
    assert_eq!(fixture["scope"]["mainnet_global_roots"], false);
    assert_eq!(fixture["scope"]["pow_key_admission"], false);
    assert_eq!(fixture["scope"]["fate_executed"], false);
    assert_eq!(fixture["scope"]["native_reopens"], 4);
    assert_eq!(fixture["profile"]["word_size"], 64);
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 7);
    assert_eq!(rows[0]["height"], ANCHOR);
    assert_eq!(rows[4]["height"], 941700);
    assert_eq!(rows[6]["height"], 941701);
    assert_eq!(block(&rows[1]).header().common().version, 5);
    assert_eq!(block(&rows[3]).header().common().version, 5);
    assert_eq!(block(&rows[5]).header().common().version, 6);
    assert_eq!(
        rows.iter()
            .map(|r| r["transactions"].as_array().unwrap().len())
            .collect::<Vec<_>>(),
        vec![0, 1, 0, 1, 0, 1, 0]
    );
    assert_eq!(
        rows[3]["transactions"][0]["inner_unsigned"],
        rows[5]["transactions"][0]["inner_unsigned"]
    );
    assert_ne!(
        rows[3]["auth_receipts"][0]["call_id"],
        rows[5]["auth_receipts"][0]["call_id"]
    );
    let pre = bytes(&rows[3]["transactions"][0]["auth_data"]);
    let post = bytes(&rows[5]["transactions"][0]["auth_data"]);
    assert_eq!(pre.len(), 128);
    assert_eq!(pre[..96], post[..96]);
    assert_eq!(&pre[96..], &[vec![0; 31], vec![7]].concat());
    assert_eq!(&post[96..], &[vec![0; 31], vec![8]].concat());
    let initial = hex::encode([vec![0; 31], vec![7]].concat());
    let pre_word = fixture["expected_pre_auth_word"].as_str().unwrap();
    let post_word = fixture["expected_post_auth_word"].as_str().unwrap();
    assert_ne!(pre_word, post_word);
    assert!(rows[0]["ga_observation"]["stored_word"].is_null());
    assert_eq!(
        rows[1..]
            .iter()
            .map(|r| r["ga_observation"]["stored_word"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec![
            initial.as_str(),
            initial.as_str(),
            pre_word,
            pre_word,
            post_word,
            post_word
        ]
    );
    assert_eq!(
        rows.iter()
            .map(|r| r["ga_observation"]["ga_nonce"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        vec![5, 6, 6, 6, 6, 6, 6]
    );
    let signer = ae_crypto::Ed25519SecretKey::from_seed(
        &bytes(&fixture["fixture_signing_seed"]).try_into().unwrap(),
    )
    .public_key();
    assert_eq!(key_header(&rows[0]).miner, signer.0);
    let (mut reward_history, mut vm) = history(fixture["context"].as_array().unwrap());
    assert_eq!(reward_history.len() + rows.len() - 1, 264);
    let identity = Identity::new(
        &NetworkProfile::mainnet(),
        genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
        blake2b_256(FIXTURE.as_bytes()),
    );
    let directory = Temp::new();
    let mut db = Arc::new(Database::open(&directory.0, identity.clone()).unwrap());
    seed_basic(&db, &fixture);
    db = reopen(db, &directory, &identity, &rows[..1]);
    for index in 1..rows.len() {
        let record = transition(
            &db,
            &rows[index - 1],
            &rows[index],
            &reward_history,
            Arc::new(vm.clone()),
        );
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
            reward_history.insert(
                id,
                rewards::Record {
                    header: key,
                    fees: Some(record.fees),
                    reported_fraud: Some(false),
                },
            );
        }
        if matches!(index, 1 | 4 | 6) {
            db = reopen(db, &directory, &identity, &rows[..=index]);
        }
    }
    verify_stored(&db, rows);
    for row in fixture["context"].as_array().unwrap().iter().take(257) {
        assert!(db.db.get(marker(hash(&row["hash"]))).unwrap().is_none());
    }
    check_history(&vm, &key_header(&rows[6]));
    let weak = Arc::downgrade(&db);
    drop(db);
    assert!(weak.upgrade().is_none());
}
