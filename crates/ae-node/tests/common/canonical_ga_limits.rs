// Only the original six transactions enter the chain. Each signed variant is
// evaluated against a fresh overlay of its exact predecessor after reopening.
use super::*;
use ae_crypto::Ed25519SecretKey;

#[tokio::test]
async fn ceres_ga_contract_gas_failures_and_value_transfers_profile_0() {
    replay_limits(0).await;
}

#[tokio::test]
async fn ceres_ga_contract_gas_failures_and_value_transfers_profile_1() {
    replay_limits(1).await;
}

async fn replay_limits(profile_index: usize) {
    let data = include_bytes!("../fixtures/ga_create_limits.json");
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(data).0),
        "99d2f6785afc8e17f34b6156587d351cbb1681117fe34fca43976aa56397c491"
    );
    let mut native: J = serde_json::from_slice(data).unwrap();
    let mut input = fixture(crate::GA_CREATE);
    input["fate_profiles"] = native["fate_profiles"].take();
    input["ga_limits"] = native["groups"].take();
    replay_value(input, Protocol::Ceres, profile_index).await;
}

fn variant(original: &SignedTransaction<Transaction>, run: &J) -> SignedTransaction<Transaction> {
    let tx = original.transaction();
    let TransactionLeaf::Contract(leaf) = tx.leaf() else {
        panic!("expected contract")
    };
    let mut leaf = leaf.clone();
    assert_eq!(leaf.gas(), &100_000.into());
    leaf.set_gas(number(&run["gas"]));
    leaf.set_amount(number(&run["amount"]));
    let mut changed = Transaction::new(TransactionLeaf::Contract(leaf));
    let mut limits = run["limits"].as_array().unwrap().iter().rev();
    let mut signatures = vec![];
    // The wire envelopes are built inside out. The native limits list is
    // ordered from the outermost authorization to the innermost one.
    for layer in tx.layers() {
        assert!(layer.inner_signatures().is_empty());
        let mut wrapper = layer.wrapper().clone();
        let payer = match &mut wrapper {
            Wrapper::GaMeta(meta) => {
                assert_eq!(meta.gas, 50_000.into());
                meta.gas = number(limits.next().unwrap());
                None
            }
            Wrapper::PayingFor(p) => Some(p.payer),
        };
        changed = changed.wrap(wrapper, vec![]);
        if let Some(payer) = payer {
            // Same synthetic sponsor as the retained ae_rust_minerva history.
            let mut seed = [0u8; 32];
            seed[31] = 1;
            let key = Ed25519SecretKey::from_seed(&seed);
            assert_eq!(key.public_key(), payer);
            let mut message = b"ae_rust_minerva".to_vec();
            message.extend(changed.encode());
            signatures.push(key.sign(&message));
        }
    }
    assert!(limits.next().is_none());
    let signed = SignedTransaction::new(changed, signatures);
    assert_eq!(signed.hash(), hash(&run["txhash"]));
    if run["mode"] == "original" {
        assert_eq!(signed.encode(), original.encode());
    } else {
        assert_ne!(signed.hash(), original.hash());
    }
    signed
}

fn store<S: NodeReader>(trees: &Trees<S, S>, key: [u8; 32]) -> J {
    let Some(ct) = trees.contracts.lookup(key, Default::default()).unwrap() else {
        return J::Null;
    };
    J::Array(
        ct.store
            .unwrap()
            .contents()
            .unwrap()
            .into_iter()
            .map(|(k, v)| json!([hex::encode(k), hex::encode(v)]))
            .collect(),
    )
}

fn observed_call<S: NodeReader>(
    trees: &Trees<S, S>,
    prefix: [u8; 32],
    id: Hash256,
    expected: &J,
) -> Option<Call> {
    let actual = trees.calls.lookup(&prefix, id.0).unwrap();
    if let Some(call) = &actual {
        assert_eq!(call.id, id.0);
        assert_eq!(call.serialize().unwrap(), bytes(expected));
    } else {
        assert!(expected.is_null());
    }
    actual
}

fn check_effects<S: NodeReader>(
    trees: &Trees<S, S>,
    step: &J,
    run: &J,
    signed: &SignedTransaction<Transaction>,
    result: &transactions::Receipt,
    height: &Unsigned,
) {
    let post = &run["post"];
    let tx = signed.transaction().view();
    let mode = run["mode"].as_str().unwrap();
    let failed_inner = mode.starts_with("inner_");
    let exhausted = matches!(mode, "leaf_short" | "leaf_dry" | "pay_short" | "pay_dry");
    let owner = hash(&step["owner"]["public"]).0;
    let auth = hash(&step["contract"]["pubkey"]).0;
    let target = hash(&step["target"]).0;
    assert_eq!(result.transaction_hash, Some(signed.hash()));
    assert_eq!(result.gas, number(&run["used_gas"]));
    assert_eq!(
        result.events.len(),
        run["events"].as_u64().unwrap() as usize
    );
    assert_eq!(trees.roots().hash(), hash(&post["root"]));
    let roots = Roots::of(trees)
        .array()
        .map(|r| r.map(|h| hex::encode(h.0)).unwrap_or_default());
    assert_eq!(json!(roots), post["roots"]);
    let deep = transactions::accounting::deep_fee(tx, trees).unwrap();
    assert_eq!(deep, integer(&run["deep_fee"]));
    let gas = transactions::accounting::used_gas(tx, height, Protocol::Ceres, trees).unwrap();
    assert_eq!(gas, integer(&run["used_gas"]));
    for (name, key) in [
        ("owner", owner),
        ("sponsor", hash(&step["sponsor"]["public"]).0),
        ("target", target),
    ] {
        let account = trees.accounts.lookup(AccountPublicKey(key)).unwrap();
        if let Some(a) = account {
            assert_eq!(a.serialize().unwrap(), bytes(&post[name]));
        } else {
            assert_eq!(name, "target");
            assert!(post[name].is_null());
        }
    }
    assert_eq!(store(trees, auth), post["auth_store"]);
    assert_eq!(store(trees, target), post["target_store"]);
    let layers = step["layers"].as_array().unwrap();
    assert_eq!(
        post["authorization"].as_array().unwrap().len(),
        layers.len()
    );
    let counter = integer(&step["counter"]) - BigInt::from(u8::from(failed_inner));
    assert_eq!(state_value(trees, auth, 1), Value::Integer(counter));
    for (depth, layer) in layers.iter().enumerate() {
        let id = ga_call_id(hash(&layer["auth_id"]).0, auth);
        let call = observed_call(trees, owner, id, &post["authorization"][depth]);
        if depth == 0 {
            assert_eq!(call, result.call);
        }
        if failed_inner {
            if depth == 0 {
                let call = call.unwrap();
                assert_eq!(call.return_type, ReturnType::Error);
                assert_eq!(call.return_value, b"inner_transaction_failed");
                assert_eq!(deep, BigInt::from(FEE));
            } else {
                assert!(call.is_none());
            }
        } else {
            assert_eq!(call.unwrap().return_type, ReturnType::Ok);
        }
    }
    let id = ga_call_id(hash(&layers.last().unwrap()["auth_id"]).0, target);
    let leaf = observed_call(trees, target, id, &post["leaf"]);
    if failed_inner {
        assert!(leaf.is_none());
        assert!(post["target_store"].is_null());
    } else if exhausted {
        let leaf = leaf.unwrap();
        assert_eq!(leaf.return_type, ReturnType::Error);
        assert_eq!(leaf.gas_used, number(&run["gas"]));
        if run["dry"] == true {
            assert_eq!(leaf.return_value, b"Out of gas");
        } else {
            assert!(leaf.return_value.is_empty());
        }
    } else {
        assert_eq!(leaf.unwrap().return_type, ReturnType::Ok);
    }
}

pub(super) fn verify_reopened(lab: &Lab, specification: &Specification, fixture: &J) {
    let (opened, _) = prepared(lab, Protocol::Ceres, specification);
    let db = opened.configured().chain().database();
    let execution = opened.configured().execution().execution();
    let view = db.view().unwrap();
    let status = view.status();
    let cursor = db.events().cursor();
    let rows = fixture["ga_create"]["blocks"].as_array().unwrap();
    assert_eq!(status.tip, Some(hash(&rows.last().unwrap()["hash"])));
    let groups = fixture["ga_limits"].as_array().unwrap();
    assert_eq!(groups.len(), 6);
    let mut accepted = 0;
    let mut rejected = 0;
    for (position, &index) in [1usize, 2, 5, 6, 9, 10].iter().enumerate() {
        let step = &fixture["ga_create"]["steps"][position];
        let group = &groups[position];
        let row = &rows[index];
        assert_eq!(group["index"], index);
        assert_eq!(group["hash"], row["hash"]);
        assert_eq!(group["previous"], rows[index - 1]["hash"]);
        let previous = hash(&group["previous"]);
        let id = hash(&row["hash"]);
        let from = view.require_record(previous).unwrap();
        let to = view.require_record(id).unwrap();
        assert_eq!(from.roots.state.hash(), hash(&group["parent_root"]));
        let Block::Micro(micro) = block(row) else {
            panic!("expected micro")
        };
        let [original] = micro.transactions.as_slice() else {
            panic!("one signed envelope")
        };
        let common = &micro.header.common;
        assert_eq!(common.previous_hash, previous.0);
        assert_eq!(Protocol::try_from(common.version).unwrap(), Protocol::Ceres);
        let ae_codec::headers::Header::Key(key) = view
            .require_header(Hash256(common.previous_key_hash))
            .unwrap()
        else {
            panic!("expected generation key")
        };
        let height = number(&row["height"]);
        execution.with_config(|base|{
            let template=base.fate.unwrap();
            let mut environment=template.environment.clone();
            environment.key_hash=common.previous_key_hash;
            environment.beneficiary=key.beneficiary;
            environment.difficulty=BigInt::from(ae_consensus::on_demand::TAG);
            environment.timestamp=micro.header.time.into();
            let fate=ae_execution::contracts::fate::Config{environment:&environment,..template.with_control(None)};
            let config=transactions::Config{fate:Some(&fate),..*base};
            for run in group["runs"].as_array().unwrap(){
                let mut trees=from.roots.load(Overlay::new(view.source().clone(),OverlayLimits{nodes:10_000,bytes:16*1024*1024})).unwrap();
                let mut context=ae_execution::Context::transaction(common.height,Protocol::Ceres);
                context.dry_run=run["dry"].as_bool().unwrap();
                let signed=variant(original,run);
                let result=transactions::execute_signed(&signed,&mut trees,&context,&config);
                if let Some(reason)=run.get("rejected"){
                    assert_eq!(reason,"authentication_failed");
                    assert!(matches!(result,Err(transactions::Error::Contract(e)) if matches!(*e,ae_execution::contracts::Error::Rejected("authentication_failed"))));
                    assert_eq!(Roots::of(&trees),from.roots);
                    rejected+=1;
                }else{
                    let receipt=result.unwrap();
                    check_effects(&trees,step,run,&signed,&receipt,&height);
                    accepted+=1;
                    if run["mode"]=="original"{
                        assert_eq!(Roots::of(&trees),to.roots);
                    }
                }
            }
        });
        assert_eq!(view.location(original.hash()).unwrap(), Some(id));
        assert_eq!(db.view().unwrap().require_record(previous).unwrap(), from);
        assert_eq!(db.view().unwrap().require_record(id).unwrap(), to);
    }
    assert_eq!((accepted, rejected), (41, 12));
    assert_eq!(db.view().unwrap().status(), status);
    assert_eq!(db.events().cursor(), cursor);
    assert!(db.pool_view().unwrap().members(32).unwrap().is_empty());
}
