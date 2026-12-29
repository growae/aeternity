// Ceres with a mutable FATE1 GA, a basic responder and a fee payer.
use super::*;
use ae_execution::{Event as Primitive, contracts};
use ae_state::{
    calls::ga_call_id,
    channels::{Nonce, channel_id},
};
use ae_sync::chain::query::transactions::{self as queries, Request};
use ae_tx::{TransactionLeaf, Wrapper, channels::Operation};
use ae_types::{Id, IdTag};
use ae_vm_fate::value::Value;
use ga_nested::{account, integer};
use std::collections::BTreeSet;

#[path = "canonical_ga_channel_recovery.rs"]
mod recovery;

const FEE: u64 = 1_000_000_000_000;
const PRICE: u64 = 1_000_000;
const LABELS: [&str; 6] = [
    "nested_open",
    "sponsored_deposit",
    "same_round",
    "sponsored_withdraw",
    "responder_deposit",
    "sponsored_mutual",
];

pub(super) fn fixture(fixtures: [(&str, &str); 3]) -> J {
    let mut result = ga_nested::tail_fixture(fixtures, "ga_channel", 192);
    let base = result["blocks"][416]["hash"].clone();
    let data = &mut result["ga_channel"];
    let steps = data["steps"].as_array().unwrap().clone();
    let rows = data["blocks"].as_array_mut().unwrap();
    assert_eq!(rows[0]["previous"], base);
    assert_eq!(rows[0]["height"], 383);
    assert_eq!(rows.last().unwrap()["height"], 568);
    assert_eq!(
        rows.iter().filter(|r| r.get("snapshot").is_some()).count(),
        18
    );
    assert_eq!(rows.iter().filter(|r| r["kind"] == "micro").count(), 6);
    // Associate the native publication expectations with their import only
    // after validating the signed fixture digest and prefix.
    for (row, step) in rows.iter_mut().filter(|r| r["kind"] == "micro").zip(steps) {
        assert_eq!(row["hash"], step["hash"]);
        row["ga_channel_publication"] = json!({
            "channel_events":step["channel_events"], "delta_events":step["delta_events"]
        });
    }
    result
}

pub(super) async fn replay(lab: &Lab, specification: &Specification, fixture: &J) {
    ga_nested::replay_tail(
        lab,
        specification,
        fixture,
        &fixture["ga_channel"],
        [192, 13, 6],
        observations,
    )
    .await;
}

pub(super) fn publication(payload: &ae_chain::publication::Payload, expected: &J) {
    let mut channels = Vec::new();
    let mut deltas = Vec::new();
    for effect in payload.effects() {
        let Effect::Transaction { event, .. } = effect else {
            continue;
        };
        let (account, amount, debit, description) = match &event.value {
            transactions::Event::Channel {
                channel,
                transaction_hash,
                transaction_type,
            } => {
                assert_eq!(*transaction_hash, event.transaction_hash);
                assert_eq!(*transaction_type, event.transaction_type);
                // The native transaction stream places the channel event
                // after every balance delta, including the outer payer's.
                assert_eq!(
                    deltas.len(),
                    expected["delta_events"].as_array().unwrap().len()
                );
                channels.push(json!({"channel":hex::encode(channel),
                    "transaction_hash":hex::encode(transaction_hash.0),
                    "transaction_type":transaction_type.native_name()}));
                continue;
            }
            transactions::Event::Primitive(Primitive::FeeDebit { account, amount }) => {
                (account, amount, true, "Chain.fee")
            }
            transactions::Event::Primitive(Primitive::ContractDelta {
                account,
                amount,
                debit,
                info,
            })
            | transactions::Event::Contract(contracts::Event::Delta {
                account,
                amount,
                debit,
                info,
            }) => (account, amount, *debit, *info),
            other => panic!("unexpected GA channel effect {other:?}"),
        };
        let sign = if debit { Sign::Minus } else { Sign::Plus };
        let amount = BigInt::from_bytes_be(sign, amount.as_bytes());
        deltas.push(
            json!({"public":hex::encode(account.0),"amount":amount.to_string(),
            "info":description,"transaction_hash":hex::encode(event.transaction_hash.0),
            "transaction_type":event.transaction_type.native_name()}),
        );
    }
    assert_eq!(J::Array(channels), expected["channel_events"]);
    assert_eq!(J::Array(deltas), expected["delta_events"]);
}

fn check_state<S: NodeReader>(trees: &Trees<S, S>, fixture: &J, stage: &J) {
    let ga = &fixture["ga_forks"];
    let data = &fixture["ga_channel"];
    let channel = hash(&data["channel_id"]).0;
    let owner = AccountPublicKey(hash(&ga["owner"]).0);
    let responder = AccountPublicKey(hash(&ga["funder"]).0);
    let alias = hash(&data["auth_store_key"]);
    let actual = trees.channels.lookup(channel).unwrap();
    let expected = &stage["channel"];
    if expected.is_null() {
        assert!(actual.is_none());
        assert!(trees.channels.root_hash().is_none());
    } else {
        let ch = actual.unwrap();
        assert_eq!(ch.public_key, channel);
        assert_eq!(ch.for_client().unwrap(), expected["public"]);
        assert_eq!(ch.peers(), [owner, responder]);
        assert_eq!(ch.serialize().unwrap(), bytes(&expected["encoded"]));
        assert_eq!(ch.object_version, 3);
        assert!(ch.is_active() && ch.responder_auth.is_none());
        let auth = ch.initiator_auth.as_ref().unwrap();
        assert_eq!(auth.contract.value, hash(&ga["contract"]).0);
        assert_eq!(auth.function, bytes(&ga["auth_fun"]));
        assert_eq!(ch.auth_store_key(Id::new(IdTag::Account, owner.0)), alias);
        assert_eq!(hash(&expected["auth_store_key"]), alias);
        assert_eq!(ch.channel_amount, number(&expected["amount"]));
        assert_eq!(ch.round, number(&expected["round"]));
        assert_eq!(ch.state_hash, bytes(&expected["state_hash"]));
        assert_eq!(ch.channel_reserve, 1.into());
        assert_eq!(ch.lock_period, 5.into());
    }
    assert!(!trees.contracts.is_contract(alias.0).unwrap());
    let copied = trees.contracts.read_store(alias.0);
    if stage["label"] == "anchor" {
        assert!(matches!(
            copied,
            Err(ae_state::contracts::Error::NoSuchStore)
        ));
        return;
    }
    // The channel's copy remains at authorization 10 while the owner's store
    // advances, even across the same-round rejection and after mutual close.
    assert_eq!(stage["store_marker"], "00");
    assert_eq!(stage["copied_store"], data["steps"][0]["contract"]["store"]);
    let actual = copied.unwrap().contents().unwrap();
    assert_eq!(
        actual.into_iter().collect::<Vec<_>>(),
        pairs(&stage["copied_store"])
    );
}

fn check_proofs<S: NodeReader>(trees: &Trees<S, S>, fixture: &J, stage: &J, expected: &J) {
    use ae_state::transport::{Error, Proofs, proof::ProofRange};
    use ae_trie::Nibbles;
    let limits = Default::default();
    assert_eq!(stage["hash"], expected["hash"]);
    let accounts = ["owner", "responder", "sponsor"]
        .map(|role| AccountPublicKey(hash(&stage[role]["public"]).0));
    let contract = hash(&fixture["ga_forks"]["contract"]).0;
    let check = |proof: &Proofs, digest: &J| {
        let wire = proof.serialize(limits).unwrap();
        assert_eq!(ae_crypto::blake2b_256(&wire), hash(digest));
        let decoded = Proofs::deserialize(&wire, limits).unwrap();
        assert_eq!(&decoded, proof);
        assert_eq!(decoded.hash(), trees.roots().hash());
        assert_eq!(
            decoded.calls_hash(),
            trees.calls.root_hash().unwrap_or(Hash256::ZERO)
        );
        for key in accounts {
            let account = trees.accounts.lookup(key).unwrap().unwrap();
            decoded.verify_account(key, &account, limits).unwrap();
            assert_eq!(decoded.lookup_account(key, limits).unwrap(), Some(account));
        }
        let record = trees.contracts.record(contract).unwrap().unwrap();
        let store = trees
            .contracts
            .read_store(contract)
            .unwrap()
            .contents()
            .unwrap();
        decoded
            .verify_contract(contract, &record, &store, limits)
            .unwrap();
        assert_eq!(
            decoded.lookup_contract(contract, limits).unwrap(),
            Some((record, store))
        );
        decoded
    };
    let mut proof = Proofs::from_trees(trees);
    for key in accounts {
        proof.add_account(key, &trees.accounts, limits).unwrap();
    }
    proof
        .add_contract(contract, &trees.contracts, limits)
        .unwrap();
    let mut proof = check(&proof, &expected["normal"]);
    // The private copy has a store marker but no contract record. Prove
    // its raw keys separately from the GA's changing authorization state.
    let alias = hash(&fixture["ga_channel"]["auth_store_key"]).0;
    let prefix = ae_state::contracts::store_id(alias);
    let part = proof.contracts.as_mut().unwrap();
    let tree = trees.contracts.tree();
    if stage["label"] == "anchor" {
        assert!(expected["extended"].is_null());
        assert_eq!(part.add(&prefix, tree, limits), Err(Error::NotPresent));
        check(&proof, &expected["normal"]);
        return;
    }
    let store = pairs(&stage["copied_store"]);
    let full: Vec<_> = store
        .iter()
        .map(|(k, v)| ([prefix.as_slice(), k].concat(), v.clone()))
        .collect();
    part.add(&prefix, tree, limits).unwrap();
    for (k, v) in &full {
        part.add(k, tree, limits).unwrap();
        part.verify(k, &Leaf::Bytes(v.clone()), limits).unwrap();
        assert_eq!(
            part.lookup(k, limits).unwrap(),
            Some(Leaf::Bytes(v.clone()))
        );
    }
    part.add(&prefix, tree, limits).unwrap();
    let decoded = check(&proof, &expected["extended"]);
    let view = decoded.contracts.as_ref().unwrap().view(limits).unwrap();
    let range = ProofRange::WithPrefix(Nibbles::from_bytes(&prefix));
    assert!(matches!(
        view.iterator_from(&[], range.clone()),
        Err(Error::BadProof)
    ));
    for (cursor, rows) in [
        (prefix.as_slice(), full.as_slice()),
        (&full[0].0[..], &full[1..]),
    ] {
        let actual = view
            .iterator_from(cursor, range.clone())
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(actual, rows);
    }
    let sub = view.read_only_subtree(&prefix).unwrap();
    assert_eq!(sub.root_hash(), Some(hash(&expected["subtree"])));
    assert_eq!(entries(&sub), store);
}

fn check_leaf(
    tx: &ae_tx::ChannelTransaction,
    i: usize,
    owner: AccountPublicKey,
    responder: AccountPublicKey,
    channel: [u8; 32],
) {
    assert_eq!(tx.nonce(), &Unsigned::from(if i == 4 { 26u64 } else { 0 }));
    assert_eq!(tx.fee(), &FEE.into());
    assert_eq!(tx.origin().unwrap(), if i == 4 { responder } else { owner });
    assert_eq!(tx.ttl(), &0.into());
    let mut state = [0u8; 32];
    state[31] = [1, 2, 99, 3, 4, 0][i];
    match (i, tx.operation()) {
        (
            0,
            Operation::Create {
                initiator,
                responder: other,
                initiator_amount,
                responder_amount,
                state_hash,
                ..
            },
        ) => {
            assert_eq!((*initiator, *other), (owner, responder));
            assert_eq!(*state_hash, state);
            assert_eq!(initiator_amount, &1_000_000_000_000_000u64.into());
            assert_eq!(responder_amount, &2_000_000_000_000_000u64.into());
        }
        (
            1 | 2 | 4,
            Operation::Deposit {
                channel: key,
                amount,
                round,
                state_hash,
                ..
            },
        )
        | (
            3,
            Operation::Withdraw {
                channel: key,
                amount,
                round,
                state_hash,
                ..
            },
        ) => {
            assert_eq!(*key, channel);
            assert_eq!(*state_hash, state);
            assert_eq!(amount, &[0u64, 17, 23, 5, 19][i].into());
            assert_eq!(round, &[0u64, 2, 2, 3, 4][i].into());
        }
        (
            5,
            Operation::CloseMutual {
                channel: key,
                initiator_amount,
                responder_amount,
                ..
            },
        ) => {
            assert_eq!(*key, channel);
            assert_eq!(initiator_amount, &1_000_000_000_000_012u64.into());
            assert_eq!(responder_amount, &2_000_000_000_000_019u64.into());
        }
        _ => panic!("wrong channel operation {}", LABELS[i]),
    }
}

fn charge<S: NodeReader>(
    trees: &Trees<S, S>,
    step: &J,
    tx: &Transaction,
    height: &Unsigned,
    gas: u64,
    i: usize,
) -> BigInt {
    let deep = transactions::accounting::deep_fee(tx.view(), trees).unwrap();
    assert_eq!(deep, integer(&step["deep_fee"]));
    // A failed inner deposit pays the GA layer only. The basic responder
    // pays its own leaf fee when it originates the last deposit.
    assert_eq!(deep, BigInt::from(FEE * [3, 3, 1, 3, 2, 3][i]));
    let used =
        transactions::accounting::used_gas(tx.view(), height, Protocol::Ceres, trees).unwrap();
    assert_eq!(used, integer(&step["used_gas"]));
    let gas_fee = BigInt::from(gas * PRICE);
    assert_eq!(gas_fee, integer(&step["gas_fee"]));
    let total = deep + gas_fee;
    assert_eq!(total, integer(&step["charge"]));
    let actual = ["owner", "responder", "sponsor"]
        .map(|who| integer(&step["before"][who]["balance"]) - integer(&step[who]["balance"]));
    let expected: [BigInt; 3] = match i {
        0 => [
            &total + 1_000_000_000_000_000u64,
            2_000_000_000_000_000u64.into(),
            0.into(),
        ],
        1 => [17.into(), 0.into(), total.clone()],
        2 => [total.clone(), 0.into(), 0.into()],
        3 => [(-5).into(), 0.into(), total.clone()],
        4 => [&total - FEE, (FEE + 19).into(), 0.into()],
        5 => [
            (-1_000_000_000_000_012i64).into(),
            (-2_000_000_000_000_019i64).into(),
            total.clone(),
        ],
        _ => unreachable!(),
    };
    assert_eq!(actual, expected, "{}", LABELS[i]);
    total
}

fn observations(db: &ae_storage::Database, fixture: &J) {
    let view = db.view().unwrap();
    let data = &fixture["ga_channel"];
    let ga = &fixture["ga_forks"];
    let owner = AccountPublicKey(hash(&ga["owner"]).0);
    let responder = AccountPublicKey(hash(&ga["funder"]).0);
    let sponsor = AccountPublicKey(hash(&ga["sponsor"]).0);
    let contract = hash(&ga["contract"]).0;
    let channel = hash(&data["channel_id"]);
    let rows = data["blocks"].as_array().unwrap();
    let steps = data["steps"].as_array().unwrap();
    let stages = data["stages"].as_array().unwrap();
    let revisited = data["revisited"].as_array().unwrap();
    let selected: Vec<_> = rows
        .iter()
        .filter(|row| {
            stages.iter().any(|stage| stage["hash"] == row["hash"])
                || matches!(row["height"].as_u64().unwrap(), 563 | 565 | 567)
        })
        .collect();
    assert_eq!(revisited.len(), 16);
    assert_eq!(selected.len(), revisited.len());
    for (row, point) in selected.iter().zip(revisited) {
        assert_eq!(row["hash"], point["hash"]);
        assert_eq!(row["state"], point["root"]);
        assert_eq!(row["height"], point["height"]);
        verify(db, row);
    }
    let raw = include_str!("../fixtures/ga_channel_proofs.json");
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(raw.as_bytes()).0),
        "a53fb1aa254af0f94b602fea753ee89cb6fac677410cc845591da6d3c1f54de0"
    );
    let proofs: Vec<J> = serde_json::from_str(raw).unwrap();
    assert_eq!(proofs.len(), stages.len());
    for (stage, proof) in stages.iter().zip(&proofs) {
        ga_nested::stage(db, fixture, stage);
        let trees = view
            .trees(hash(&stage["hash"]), Default::default())
            .unwrap();
        account(&trees, &stage["responder"]);
        check_state(&trees, fixture, stage);
        check_proofs(&trees, fixture, stage, proof);
    }
    assert_eq!(steps[1]["channel"], steps[2]["channel"]);
    assert_eq!(steps[4]["channel"]["round"], 4);
    assert!(steps[5]["channel"].is_null());
    let mut counter = 8u64;
    let mut auth_ids = BTreeSet::new();
    let mut charges = Vec::new();
    let micros = rows.iter().filter(|row| row["kind"] == "micro");
    for (i, (step, row)) in steps.iter().zip(micros).enumerate() {
        assert_eq!(step["label"], LABELS[i]);
        assert_eq!(step, &stages[[1usize, 2, 4, 5, 7, 8][i]]);
        assert_eq!(row["height"], 383 + 2 * (i / 2));
        assert_eq!(row["protocol"], 6);
        let height = number(&row["height"]);
        let id = hash(&row["hash"]);
        let trees = view.trees(id, Default::default()).unwrap();
        let before = view
            .trees(hash(&row["previous"]), Default::default())
            .unwrap();
        assert_eq!(step["before"]["hash"], row["previous"]);
        assert_eq!(step["before"]["counter"], counter);
        for (who, key) in [
            ("owner", owner),
            ("responder", responder),
            ("sponsor", sponsor),
        ] {
            account(&before, &step["before"][who]);
            assert_eq!(hash(&step["before"][who]["public"]).0, key.0);
            assert_eq!(hash(&step[who]["public"]).0, key.0);
        }
        assert_eq!(step["responder"]["nonce"], [25, 25, 25, 25, 26, 26][i]);
        assert_eq!(step["sponsor"]["nonce"], [2, 3, 3, 4, 4, 5][i]);
        let Block::Micro(m) = block(row) else {
            panic!("channel microblock")
        };
        let [signed] = m.transactions.as_slice() else {
            panic!("one channel envelope")
        };
        assert_eq!(signed.encode(), bytes(&step["signed"]));
        assert_eq!(signed.hash(), hash(&step["transaction_hash"]));
        let sponsored = matches!(i, 1 | 3 | 5);
        assert_eq!(signed.signatures().len(), usize::from(sponsored));
        let tx = signed.transaction();
        let mut current = tx.view();
        if sponsored {
            let layer = current.layer().unwrap();
            let Wrapper::PayingFor(p) = layer.wrapper() else {
                panic!("payer")
            };
            assert_eq!(p.payer, sponsor);
            assert_eq!(p.nonce, number(&step["sponsor"]["nonce"]));
            assert_eq!(p.fee, FEE.into());
            assert!(layer.inner_signatures().is_empty());
            current = current.inner().unwrap();
        }
        let layers = step["layers"].as_array().unwrap();
        assert_eq!(layers.len(), if i == 0 { 2 } else { 1 });
        let mut gas = 0;
        for (depth, observed) in layers.iter().enumerate() {
            let layer = current.layer().unwrap();
            let Wrapper::GaMeta(meta) = layer.wrapper() else {
                panic!("GA")
            };
            let last = depth + 1 == layers.len();
            assert_eq!(layer.inner_signatures().len(), usize::from(last));
            assert_eq!(meta.account, owner);
            assert_eq!(meta.gas, 50_000.into());
            assert_eq!(meta.gas_price, PRICE.into());
            assert_eq!(meta.abi_version, 3.into());
            assert_eq!(meta.fee, FEE.into());
            assert_eq!(meta.ttl, None);
            counter += 1;
            let data = ae_vm_fate::abi::create_calldata(
                b"authorize",
                vec![Value::Integer(counter.into())],
                Default::default(),
            )
            .unwrap();
            assert_eq!(meta.auth_data, data);
            assert_eq!(meta.auth_data, bytes(&observed["auth_data"]));
            let auth = meta.auth_id();
            assert!(auth_ids.insert(auth));
            assert_eq!(auth, hash(&observed["auth_id"]));
            let inner = current.inner().unwrap();
            let mut wire = fixture["network_id"].as_str().unwrap().as_bytes().to_vec();
            wire.extend(inner.encode());
            let digest = ae_crypto::blake2b_256(&meta.serialize_auth_data(&wire));
            assert_eq!(digest, hash(&observed["auth_hash"]));
            if last {
                let loaded = trees
                    .contracts
                    .lookup(contract, Default::default())
                    .unwrap()
                    .unwrap();
                let store = loaded.store.unwrap().contents().unwrap();
                assert_eq!(
                    ae_vm_fate::encoding::decode(&store[&vec![0, 2]], Default::default()).unwrap(),
                    Value::Variant {
                        arities: vec![0.into(), 1.into()],
                        tag: 1,
                        values: vec![Value::Bytes(digest.0.to_vec())]
                    }
                );
            }
            if i == 0 {
                let derived = channel_id(owner, Nonce::Hash(auth.0), responder);
                assert_eq!(derived == channel, last);
                if !last {
                    assert!(trees.channels.lookup(derived.0).unwrap().is_none());
                }
            }
            let call_id = ga_call_id(auth.0, contract);
            let expected = &observed["call"];
            assert_eq!(call_id, hash(&observed["call_id"]));
            assert_eq!(call_id, hash(&expected["id"]));
            assert_eq!(hash(&expected["tree_prefix"]).0, owner.0);
            let call = trees.calls.lookup(&owner.0, call_id.0).unwrap().unwrap();
            assert_eq!(call.serialize().unwrap(), bytes(&expected["encoded"]));
            assert_eq!(call.contract, contract);
            assert_eq!(call.caller.value, owner.0);
            assert_eq!(call.nonce, 0.into());
            assert_eq!(call.height, height);
            assert_eq!(call.gas_price, PRICE.into());
            assert_eq!(call.gas_used, 2326.into());
            assert_eq!(observed["success"], i != 2);
            if i == 2 {
                assert_eq!(call.return_type, ReturnType::Error);
                assert_eq!(call.return_value.as_slice(), b"inner_transaction_failed");
            } else {
                assert_eq!(call.return_type, ReturnType::Ok);
                assert_eq!(
                    ae_vm_fate::encoding::decode(&call.return_value, Default::default()).unwrap(),
                    Value::Boolean(true)
                );
            }
            assert_eq!(
                ae_node::http::transaction::calls::call(&call, Default::default()).unwrap(),
                expected["public"]
            );
            ga_nested::historical_call(db, rows, row, meta, expected).unwrap();
            gas += call.gas_used.to_u64().unwrap();
            current = inner;
        }
        assert!(current.layers().is_empty());
        let TransactionLeaf::Channel(leaf) = current.leaf() else {
            panic!("channel leaf")
        };
        check_leaf(leaf, i, owner, responder, channel.0);
        assert_eq!(step["counter"], counter);
        assert_eq!(entries(trees.calls.tree()).len(), [2, 3, 1, 2, 1, 2][i]);
        let events = view
            .channel_events(id)
            .unwrap()
            .expect("committed event journal");
        if i == 2 {
            assert!(events.is_empty());
        } else {
            let [event] = events.as_slice() else {
                panic!("single channel event")
            };
            assert_eq!(event.channel, channel.0);
            assert_eq!(event.transaction, signed.hash());
            let kind = if sponsored {
                TransactionKind::PayingFor
            } else {
                leaf.kind()
            };
            assert_eq!(event.kind, kind);
            assert_eq!(
                step["channel_events"][0]["transaction_type"],
                kind.native_name()
            );
        }
        let info = ga_nested::ga_info(
            queries::read(db.view().unwrap(), Request::Info(signed.hash())).unwrap(),
        );
        assert_eq!(info, step["info"]);
        charges.push(charge(&trees, step, tx, &height, gas, i));
    }
    assert_eq!((counter, auth_ids.len()), (15, 7));
    rewards(db, data, &charges);
}

fn rewards(db: &ae_storage::Database, data: &J, charges: &[BigInt]) {
    let view = db.view().unwrap();
    let rows = data["blocks"].as_array().unwrap();
    let rewards = data["rewards"].as_array().unwrap();
    assert_eq!(rewards.len(), 3);
    for (i, reward) in rewards.iter().enumerate() {
        let close = 384 + 2 * i;
        let id = hash(&data["closing"][i]);
        let closing = view.require_record(id).unwrap();
        assert_eq!(
            view.require_header(id).unwrap().common().height,
            close as u64
        );
        let generation = charges[2 * i..2 * i + 2].iter().sum::<BigInt>();
        assert_eq!(
            generation,
            BigInt::from_bytes_be(Sign::Plus, closing.fees.as_bytes())
        );
        assert_eq!(generation, integer(&reward["generation_fees"]));
        assert_eq!(reward["closing"], close);
        assert_eq!(reward["height"], close + 180);
        assert!(
            view.trees(id, Default::default())
                .unwrap()
                .calls
                .root_hash()
                .is_none()
        );
        let payout = rows
            .iter()
            .find(|r| r["hash"] == reward["after_hash"])
            .unwrap();
        assert_eq!(payout["height"], close + 180);
        assert_eq!(payout["previous"], reward["before_hash"]);
        let before = view
            .trees(hash(&reward["before_hash"]), Default::default())
            .unwrap();
        let after = view
            .trees(hash(&reward["after_hash"]), Default::default())
            .unwrap();
        let deltas = reward["deltas"].as_array().unwrap();
        assert_eq!(deltas.len(), 2);
        for delta in deltas {
            let id = AccountPublicKey(hash(&delta["public"]).0);
            let old = before.accounts.lookup(id).unwrap().unwrap();
            let new = after.accounts.lookup(id).unwrap().unwrap();
            assert_eq!(old.balance(), &number(&delta["before"]));
            assert_eq!(new.balance(), &number(&delta["after"]));
            assert_eq!(new.balance(), &old.balance().add(&number(&delta["amount"])));
        }
    }
}
