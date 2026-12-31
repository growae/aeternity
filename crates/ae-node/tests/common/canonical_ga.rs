// Generalized accounts and sponsorship through the ordinary canonical pipeline.
use super::*;
use ae_state::calls::ga_call_id;
use ae_tx::{TransactionLeaf, Wrapper};
use ae_vm_fate::value::Value;

pub(super) fn fixture(fixtures: [(&str, &str); 3]) -> J {
    let [base, shared, (tail, digest)] = fixtures;
    let mut result = shared_maps::fixture([base, shared]);
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(tail.as_bytes()).0),
        digest
    );
    let tail: J = serde_json::from_str(tail).unwrap();
    assert_eq!(tail["schema"], 1);
    assert_eq!(tail["ancestor_digest"], base.1);
    assert_eq!(tail["base_digest"], shared.1);
    let rows = result["blocks"].as_array_mut().unwrap();
    assert_eq!(rows.len(), 439);
    assert_eq!(tail["base_last_hash"], rows.last().unwrap()["hash"]);
    let extra = tail["blocks"].as_array().unwrap();
    assert_eq!(extra.len(), 193);
    rows.extend(extra.iter().cloned());
    bind_events(&mut rows[439..], "sponsor");
    assert_eq!(tail["metadata"].as_object().unwrap().len(), 3);
    for key in ["closing_height", "generalized", "fate_profiles"] {
        result[key] = tail["metadata"][key].clone();
    }
    assert_eq!(result["closing_height"], 567);
    result
}
fn int(value: &Unsigned) -> BigInt {
    BigInt::from_bytes_be(Sign::Plus, value.as_bytes())
}
fn expected(value: &J) -> BigInt {
    int(&number(value))
}

pub(super) fn verify(db: &ae_storage::Database, fixture: &J) {
    let view = db.view().unwrap();
    let rows = fixture["blocks"].as_array().unwrap();
    let ga = &fixture["generalized"];
    let owner = AccountPublicKey(hash(&ga["owner"]).0);
    let sponsor = AccountPublicKey(hash(&ga["sponsor"]).0);
    let contract = hash(&ga["contract"]).0;
    let shared = hash(&fixture["shared_map"]["contract"]).0;
    let steps = ga["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 8);
    let mut owner_balance = BigInt::from(1_000_000_000_000_000_000u64);
    let mut sponsor_balance = owner_balance.clone();
    let network = fixture["network_id"].as_str().unwrap().as_bytes();
    let mut saved_hash = None;
    let mut shared_read = None;
    for (index, step) in steps.iter().enumerate() {
        let row = rows.iter().find(|r| r["hash"] == step["hash"]).unwrap();
        let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        let Block::Micro(micro) = block(row) else {
            panic!("GA micro")
        };
        assert_eq!(micro.transactions.len(), 1);
        let signed = &micro.transactions[0];
        let tx = signed.transaction();
        let metas: Vec<_> = tx
            .layers()
            .iter()
            .filter_map(|layer| match layer.wrapper() {
                Wrapper::GaMeta(meta) => Some(meta),
                _ => None,
            })
            .collect();
        assert_eq!(metas.len(), usize::from(matches!(index, 2 | 3 | 4 | 6 | 7)));
        let sponsored = matches!(index, 1 | 3 | 7);
        assert_eq!(
            tx.layers()
                .iter()
                .filter(|layer| matches!(layer.wrapper(), Wrapper::PayingFor(_)))
                .count(),
            usize::from(sponsored)
        );
        if sponsored {
            let Wrapper::PayingFor(payer) = tx.view().layer().unwrap().wrapper() else {
                panic!("outer sponsor")
            };
            assert_eq!(payer.payer, sponsor);
            assert_eq!(payer.nonce, [0, 1, 0, 2, 0, 0, 0, 4][index].into());
        }
        assert_eq!(
            signed.signatures().len(),
            usize::from(sponsored || matches!(index, 0 | 5))
        );
        let account = trees.accounts.lookup(owner).unwrap().unwrap();
        let payer = trees.accounts.lookup(sponsor).unwrap().unwrap();
        for (actual, field) in [(&account, "owner"), (&payer, "sponsor")] {
            assert_eq!(actual.serialize().unwrap(), bytes(&step[field]["encoded"]));
            assert_eq!(actual.nonce(), &number(&step[field]["nonce"]));
            assert_eq!(actual.balance(), &number(&step[field]["balance"]));
        }
        assert_eq!(account.nonce(), &u64::from(index > 0).into());
        assert_eq!(payer.nonce(), &[0, 1, 1, 2, 2, 3, 3, 4][index].into());
        if index == 0 {
            assert!(account.authorization().is_none());
        } else {
            let authorization = account.authorization().unwrap();
            assert_eq!(authorization.contract.value, contract);
            assert_eq!(authorization.function, bytes(&ga["auth_fun"]));
            verify_contract(&trees, contract, &step["authorization"]["contract"]);
            let loaded = trees
                .contracts
                .lookup_with_code(contract, Default::default())
                .unwrap()
                .unwrap()
                .0;
            let store = loaded.store.unwrap().contents().unwrap();
            let counter = [0u64, 0, 1, 2, 3, 3, 4, 5][index];
            assert_eq!(step["authorization"]["counter"], counter);
            assert_eq!(step["authorization"]["auth_fun"], ga["auth_fun"]);
            assert_eq!(
                decode_slot(&store[&vec![0, 1]]),
                Value::Integer(counter.into())
            );
            if let Some(meta) = metas.first() {
                saved_hash = Some(authorization_hash(network, row, tx, counter));
                // The two sponsored reads have identical inner bytes but different authorizations.
                if index == 3 {
                    shared_read = Some((saved_hash, meta.auth_id()));
                } else if index == 7 {
                    let (prior, auth) = shared_read.unwrap();
                    assert_eq!(saved_hash, prior);
                    assert_ne!(meta.auth_id(), auth);
                }
            }
            // The ordinary sponsor Spend between the two generations must preserve both slots.
            if let Some(h) = saved_hash {
                check_hash_slot(&store[&vec![0, 2]], h);
            } else {
                assert!(!store.contains_key(&vec![0, 2]));
            }
        }
        verify_contract(&trees, shared, &step["shared_contract"]);
        assert_eq!(
            step["shared_contract"], steps[0]["shared_contract"],
            "authorized reads leave all map storage unchanged"
        );
        let calls = step["calls"].as_array().unwrap();
        assert_eq!(calls.len(), [0, 1, 1, 2, 1, 0, 1, 2][index]);
        let mut gas_fee = BigInt::ZERO;
        for (ordinal, receipt) in calls.iter().enumerate() {
            let prefix = hash(&receipt["tree_prefix"]).0;
            let id = hash(&receipt["id"]);
            let call = trees.calls.lookup(&prefix, id.0).unwrap().unwrap();
            let auth = if ordinal == 0 {
                metas.first().copied()
            } else {
                None
            };
            historical_receipt(db, row, receipt, &call, auth);
            assert_eq!(call.contract, hash(&receipt["contract"]).0);
            assert_eq!(call.height, number(&row["height"]));
            assert_eq!(call.gas_used, number(&receipt["public"]["gas_used"]));
            assert_eq!(call.gas_price, number(&receipt["public"]["gas_price"]));
            assert!(call.log.is_empty());
            assert_eq!(
                call.return_type,
                if index == 4 {
                    ReturnType::Error
                } else {
                    ReturnType::Ok
                }
            );
            gas_fee += int(&call.gas_used) * int(&call.gas_price);
            if index == 1 {
                let TransactionLeaf::GaAttach(attach) = tx.leaf() else {
                    panic!("GA attachment")
                };
                assert_eq!(attach.owner(), owner);
                assert_eq!((attach.version().vm, attach.version().abi), (8, 3));
                assert_eq!(attach.auth_fun(), bytes(&ga["auth_fun"]));
                assert_eq!(attach.nonce(), &1.into());
                assert_eq!(prefix, contract);
                assert_eq!(id, call_id(owner.0, attach.nonce(), contract));
                assert_eq!(tx.view().layer().unwrap().inner_signatures().len(), 1);
            } else {
                let meta = metas[0];
                assert_eq!(meta.account, owner);
                assert_eq!(meta.gas, 50_000.into());
                assert_eq!(meta.abi_version, 3.into());
                assert!(meta.ttl.is_none());
                assert_eq!(id, ga_call_id(meta.auth_id().0, call.contract));
                assert_eq!(prefix, if ordinal == 0 { owner.0 } else { shared });
                if ordinal == 0 {
                    assert!(trees.calls.lookup(&contract, id.0).unwrap().is_none());
                }
                assert_eq!(call.caller.value, owner.0);
                assert_eq!(call.nonce, 0.into());
                if index == 4 {
                    assert_eq!(call.return_value, b"inner_transaction_failed");
                }
            }
        }
        let deep_fee = transactions::accounting::deep_fee(tx.view(), &trees).unwrap();
        assert_eq!(deep_fee, expected(&step["deep_fee"]));
        assert_eq!(gas_fee, expected(&step["gas_fee"]));
        let charge = deep_fee + gas_fee;
        assert_eq!(charge, expected(&step["charge"]));
        if index == 4 {
            assert_eq!(
                expected(&step["deep_fee"]),
                BigInt::from(1_000_000_000_000u64)
            );
        }
        match index {
            0 => {}
            1 | 3 | 7 => sponsor_balance -= &charge,
            2 => {
                owner_balance -= &charge + 17;
                sponsor_balance += 17;
            }
            4 => owner_balance -= &charge,
            5 => {
                owner_balance += 11;
                sponsor_balance -= &charge + 11;
            }
            6 => {
                owner_balance -= &charge + 19;
                sponsor_balance += 19;
            }
            _ => unreachable!(),
        }
        assert_eq!(int(account.balance()), owner_balance);
        assert_eq!(int(payer.balance()), sponsor_balance);
    }
    cashflow(db, rows, ga, &[385, 387]);
}

// Resolve the receipt through the production historical reader after the final
// reopen. The calls tree has already been cleared at the closing key.
pub(super) fn historical_receipt(
    db: &ae_storage::Database,
    row: &J,
    receipt: &J,
    call: &ae_state::calls::Call,
    meta: Option<&ae_tx::GaMeta>,
) {
    use ae_chain::transaction_info::{Ga, Lookup, repository::Reader};
    let view = db.view().unwrap();
    let mut reader = Reader::new(&view, Default::default()).unwrap();
    let id = hash(&receipt["id"]);
    let block = hash(&row["hash"]);
    assert_eq!(call.id, id.0);
    assert_eq!(call.serialize().unwrap(), bytes(&receipt["encoded"]));
    assert_eq!(
        ae_node::http::transaction::calls::call(call, Default::default()).unwrap(),
        receipt["public"]
    );
    if let Some(meta) = meta {
        let result = reader.ga(meta.account, meta.auth_id(), block).unwrap();
        assert_eq!(result.contract_pubkey(), id.0);
        assert_eq!(result, Ga::from_call(call.clone()).unwrap());
    } else {
        assert_eq!(reader.contract(call.contract, id, block).unwrap(), *call);
    }
}

fn decode_slot(raw: &[u8]) -> Value {
    ae_vm_fate::encoding::decode(raw, Default::default()).unwrap()
}
pub(super) fn check_hash_slot(raw: &[u8], hash: Hash256) {
    assert_eq!(
        decode_slot(raw),
        Value::Variant {
            arities: vec![0.into(), 1.into()],
            tag: 1,
            values: vec![Value::Bytes(hash.0.to_vec())],
        }
    );
}

pub(super) fn authorization_hash(
    network: &[u8],
    row: &J,
    tx: &Transaction,
    counter: u64,
) -> Hash256 {
    let mut envelope = tx.view();
    if matches!(envelope.layer().unwrap().wrapper(), Wrapper::PayingFor(_)) {
        envelope = envelope.inner().unwrap();
    }
    let layer = envelope.layer().unwrap();
    let Wrapper::GaMeta(meta) = layer.wrapper() else {
        panic!("authorization layer")
    };
    assert!(layer.inner_signatures().is_empty());
    assert_eq!(
        meta.auth_data,
        ae_vm_fate::abi::create_calldata(
            b"authorize",
            vec![Value::Integer(counter.into())],
            Default::default()
        )
        .unwrap()
    );
    let mut wire = network.to_vec();
    wire.extend(envelope.inner().unwrap().encode());
    let old = ae_crypto::blake2b_256(&wire);
    if row["protocol"].as_u64().unwrap() < 6 {
        return old;
    }
    let ceres = ae_crypto::blake2b_256(&meta.serialize_auth_data(&wire));
    assert_ne!(ceres, old);
    ceres
}

fn funding(db: &ae_storage::Database, rows: &[J], data: &J) {
    let view = db.view().unwrap();
    let payer = AccountPublicKey(hash(&data["funder"]).0);
    let fund = rows
        .iter()
        .position(|r| r["hash"] == data["funding_hash"])
        .unwrap();
    assert_eq!(rows[fund + 1]["hash"], data["steps"][0]["hash"]);
    for (row, who) in rows[fund..fund + 2].iter().zip(["sponsor", "owner"]) {
        let Block::Micro(m) = block(row) else {
            panic!("funding micro")
        };
        let [signed] = m.transactions.as_slice() else {
            panic!("single funding Spend")
        };
        let tx = signed.transaction();
        assert!(tx.layers().is_empty());
        let TransactionLeaf::Spend(spend) = tx.leaf() else {
            panic!("funding Spend")
        };
        let account = AccountPublicKey(hash(&data[who]).0);
        let before = view
            .trees(Hash256(m.header.common.previous_hash), Default::default())
            .unwrap();
        let after = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        assert!(before.accounts.lookup(account).unwrap().is_none());
        let fresh = after.accounts.lookup(account).unwrap().unwrap();
        assert_eq!(fresh.balance(), &1_000_000_000_000_000_000u64.into());
        assert_eq!(fresh.nonce(), &0.into());
        assert!(fresh.authorization().is_none());
        assert_eq!(spend.sender(), payer);
        assert_eq!(spend.recipient().value, account.0);
        assert_eq!(spend.amount(), fresh.balance());
        assert_eq!(spend.fee(), &number(&data["funding_fee"]));
        let a = before.accounts.lookup(payer).unwrap().unwrap();
        let b = after.accounts.lookup(payer).unwrap().unwrap();
        assert_eq!(b.nonce(), spend.nonce());
        assert_eq!(int(a.nonce()) + 1u8, int(b.nonce()));
        assert_eq!(
            int(a.balance()) - int(b.balance()),
            int(spend.amount()) + int(spend.fee())
        );
    }
}

// Before the closing key, only deep fees accumulate. The closing key
// incorporates gas and its full fees are paid out 180 keys later.
pub(super) fn cashflow(db: &ae_storage::Database, rows: &[J], data: &J, heights: &[u64]) {
    funding(db, rows, data);
    generations(db, rows, data, heights);
}

pub(super) fn generations(db: &ae_storage::Database, rows: &[J], data: &J, heights: &[u64]) {
    let view = db.view().unwrap();
    let steps = data["steps"].as_array().unwrap();
    let closings = data["closing"].as_array().unwrap();
    let rewards = data["rewards"].as_array().unwrap();
    assert_eq!(closings.len(), heights.len());
    assert_eq!(rewards.len(), heights.len());
    let mut observations = steps.iter();
    for (index, &height) in heights.iter().enumerate() {
        let start = rows
            .iter()
            .position(|r| r["height"] == height - 1 && r["kind"] == "key")
            .unwrap();
        let end = rows
            .iter()
            .position(|r| r["hash"] == closings[index])
            .unwrap();
        let Block::Key(open) = block(&rows[start]) else {
            panic!("opening key")
        };
        let Block::Key(close) = block(&rows[end]) else {
            panic!("closing key")
        };
        assert_eq!(close.common.height, height);
        assert_eq!(close.common.previous_key_hash, hash(&rows[start]["hash"]).0);
        let mut fees = BigInt::ZERO;
        let mut gas = BigInt::ZERO;
        for row in &rows[start + 1..end] {
            assert_eq!(row["kind"], "micro");
            if row["hash"] == data["funding_hash"] {
                fees += expected(&data["funding_fee"]);
            } else {
                let step = observations.next().unwrap();
                assert_eq!(row["hash"], step["hash"]);
                fees += expected(&step["deep_fee"]);
                gas += expected(&step["gas_fee"]);
            }
            assert_eq!(expected(&row["fees"]), fees);
        }
        fees += gas;
        let record = view.require_record(hash(&closings[index])).unwrap();
        assert_eq!(int(&record.fees), fees);
        assert!(record.roots.state.calls.is_none());
        let reward = &rewards[index];
        assert_eq!(reward["closing"], height);
        assert_eq!(reward["height"], height + 180);
        assert_eq!(expected(&reward["generation_fees"]), fees);
        let paid = hash(&reward["after_hash"]);
        assert_eq!(view.canonical_key(height + 180).unwrap(), Some(paid));
        let prior = hash(&reward["before_hash"]);
        assert_eq!(
            view.require_header(paid).unwrap().common().previous_hash,
            prior.0
        );

        let first = &fees * 4u32 / 10u32;
        let second = &fees - &first + int(&ae_protocol::coinbase::mining_reward(&height.into()));
        let mut credits = std::collections::BTreeMap::new();
        // The opening protocol governs the split even at Iris → Ceres.
        let shares = match open.common.version {
            4 | 5 => 109u32,
            6 => 0u32,
            _ => panic!("unexpected opening protocol"),
        };
        let dev1 = &first * shares / 1000u32;
        let dev2 = &second * shares / 1000u32;
        credits.insert(open.beneficiary, first - &dev1);
        credits.insert(close.beneficiary, second - &dev2);
        if shares != 0 {
            let developer: [u8; 32] =
                hex::decode("acf180557468778fc56904c0e0cfc88ae6546f265921ef15c9b7b9d1133c6d88")
                    .unwrap()
                    .try_into()
                    .unwrap();
            credits.insert(developer, dev1 + dev2);
        }
        let before = view.trees(prior, Default::default()).unwrap();
        let after = view.trees(paid, Default::default()).unwrap();
        for delta in reward["deltas"].as_array().unwrap() {
            let key = AccountPublicKey(hash(&delta["public"]).0);
            let amount = credits.remove(&key.0).unwrap();
            let a = before.accounts.lookup(key).unwrap().unwrap();
            let b = after.accounts.lookup(key).unwrap().unwrap();
            assert_eq!(a.balance(), &number(&delta["before"]));
            assert_eq!(b.balance(), &number(&delta["after"]));
            assert_eq!(amount, expected(&delta["amount"]));
            assert_eq!(int(b.balance()) - int(a.balance()), amount);
        }
        assert!(credits.is_empty());
    }
    assert!(observations.next().is_none());
}

// The retained original callback returned transaction events in this order.
// The separate Erlang conductor reverses the list for its event bus.
pub(super) fn bind_events(rows: &mut [J], name: &str) {
    let raw = include_str!("../fixtures/ga_canonical_insertion_events.json");
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(raw.as_bytes()).0),
        "c6ca717ad7808eb805a3c2b79e91113fb71faac5543398f2cbbf59085b1e12dc"
    );
    let reference: J = serde_json::from_str(raw).unwrap();
    let mut expected = reference[name].as_array().unwrap().iter();
    for row in rows.iter_mut().filter(|r| r["kind"] == "micro") {
        let entry = expected.next().unwrap();
        assert_eq!(row["hash"], entry["block"]);
        assert_eq!(
            row["transaction_observations"][0]["transaction_hash"],
            entry["transaction_hash"]
        );
        row["ga_insertion"] = entry.clone();
    }
    assert!(expected.next().is_none());
}

pub(super) fn insertion_events(payload: &ae_chain::publication::Payload, expected: &J) {
    use ae_execution::{Event as Primitive, contracts};
    assert_eq!(payload.context().origin, Origin::Received);
    let mut actual = Vec::new();
    for effect in payload.effects() {
        let Effect::Transaction {
            event,
            block,
            origin,
        } = effect
        else {
            continue;
        };
        assert_eq!(block.hash, hash(&expected["block"]));
        assert_eq!(origin, Origin::Received);
        assert_eq!(event.transaction_hash, hash(&expected["transaction_hash"]));
        assert_eq!(
            event.transaction_type.native_name(),
            expected["transaction_type"].as_str().unwrap()
        );
        let (account, amount, debit, info) = match &event.value {
            transactions::Event::Primitive(Primitive::Spend { from, to, amount }) => {
                actual.push(
                    json!({"kind":"spend","from":hex::encode(from.0),"to":hex::encode(to.0),
                    "amount":int(amount).to_string(),"info":"Spend.amount"}),
                );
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
            transactions::Event::Contract(contracts::Event::Internal(transfer)) => {
                use ae_execution::fate_chain::TransferEvent;
                match transfer {
                    TransferEvent::Delta {
                        account,
                        amount,
                        debit,
                    } => (account, amount, *debit, "Spend.amount"),
                    TransferEvent::InternalCall(spend) => {
                        assert_eq!(spend.recipient().tag, ae_types::IdTag::Account);
                        for value in [spend.nonce(), spend.ttl(), spend.fee()] {
                            assert_eq!(value, &0.into());
                        }
                        actual.push(json!({
                            "kind":"internal_call_tx", "size":spend.wire_size(),
                            "from":hex::encode(spend.sender().0),
                            "to":hex::encode(spend.recipient().value),
                            "amount":int(spend.amount()).to_string(),
                            "info":std::str::from_utf8(spend.payload()).unwrap()
                        }));
                        continue;
                    }
                    other => panic!("unexpected internal event {other:?}"),
                }
            }
            other => panic!("unexpected authorization event {other:?}"),
        };
        let delta = if debit { -int(amount) } else { int(amount) };
        actual.push(json!({"kind":"delta","account":hex::encode(account.0),"amount":delta.to_string(),"info":info}));
    }
    assert_eq!(J::Array(actual), expected["events"]);
}
