// Ceres on the private fork schedule. Two independent authorizations
// surround each sponsored create or call, including the failed calls.
use super::*;
use ae_chain::transaction_info::Error;
use ae_state::{
    calls::ga_call_id,
    contracts::{Nonce, contract_id},
};
use ae_storage::Database;
use ae_tx::{TransactionLeaf, Wrapper};
use ae_vm_fate::value::Value;
use ga_nested::integer;
use std::collections::BTreeMap;

const ANCHOR: usize = 631;
const TIP: usize = 834;
const BASE: [(&str, &str); 3] = [
    (
        include_str!("../fixtures/lima_iris_ceres_canonical.json"),
        "2c5e573c474ce948eface0f96ef143874230dae7f69b8df8f6100a3e7eeb088a",
    ),
    (
        include_str!("../fixtures/ceres_shared_maps_canonical_tail.json"),
        "54202a1ef3cb25b94782847e1c6a020bc6cfeb7a2a2787b16f6cc7ae575114cf",
    ),
    (
        include_str!("../fixtures/ceres_ga_sponsor_canonical_tail.json"),
        "c9daa32afacd7f2e382dca243c5a825212e407ee5f27c34854d7d0cfb3c29b00",
    ),
];

fn fixture() -> J {
    let mut input = generalized::fixture(BASE);
    let raw = include_bytes!("../fixtures/ceres_two_ga_canonical_tail.json");
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(raw).0),
        "032c39d848873ba8f0d1db55e1a41143be47d3fbe454d211064df30fa1385406"
    );
    let mut tail: J = serde_json::from_slice(raw).unwrap();
    assert_eq!(tail["schema"], 1);
    assert_eq!(tail["base_digest"], BASE[2].1);
    let rows = input["blocks"].as_array_mut().unwrap();
    assert_eq!(rows.len(), ANCHOR + 1);
    assert_eq!(rows[ANCHOR]["hash"], tail["base_last_hash"]);
    // Snapshots retain only changed leaves, relative to the preceding
    // snapshot. Rebuild the full eight sorted collections for comparison.
    let mut tables = BTreeMap::new();
    for (name, entries) in rows[ANCHOR]["snapshot"]["collections"].as_object().unwrap() {
        tables.insert(
            name.clone(),
            pairs(entries).into_iter().collect::<BTreeMap<_, _>>(),
        );
    }
    assert_eq!(tables.len(), 8);
    let mut count = 0;
    for mut row in tail["blocks"].as_array_mut().unwrap().drain(..) {
        assert_eq!(row["previous"], rows.last().unwrap()["hash"]);
        if row["kind"] == "key" {
            row["header"] = row["block"].clone();
        }
        if let Some(snap) = row.get_mut("snapshot") {
            count += 1;
            let changes = snap.as_object_mut().unwrap().remove("changes").unwrap();
            for (name, patch) in changes.as_object().unwrap() {
                let table = tables.get_mut(name).unwrap();
                for (key, value) in patch.as_object().unwrap() {
                    let key = hex::decode(key).unwrap();
                    if value.is_null() {
                        assert!(table.remove(&key).is_some());
                    } else {
                        table.insert(key, bytes(value));
                    }
                }
            }
            for (name, tree) in &tables {
                snap["collections"][name] = J::Array(
                    tree.iter()
                        .map(|(k, v)| {
                            json!({
                                "key":hex::encode(k),"value":hex::encode(v)
                            })
                        })
                        .collect(),
                );
            }
        }
        rows.push(row);
    }
    assert_eq!(count, 29);
    assert_eq!(rows.len(), TIP + 1);
    for key in ["closing_height", "fate_profiles", "two_ga"] {
        input[key] = tail["metadata"][key].take();
    }
    assert_eq!(input["closing_height"], 750);
    input
}

fn inspect_account<S: NodeReader>(trees: &Trees<S, S>, step: &J, data: &J, role: &str) {
    let expected = &step[role];
    let id = AccountPublicKey(hash(&data[role]).0);
    let account = trees.accounts.lookup(id).unwrap();
    if expected.is_null() {
        assert_eq!((step["index"].as_u64().unwrap(), role), (1, "sponsor"));
        assert!(account.is_none());
        return;
    }
    assert_eq!(expected["public"], data[role]);
    ga_nested::account(trees, expected);
    let index = step["index"].as_u64().unwrap();
    let account = account.unwrap();
    let attached = index >= if role == "owner" { 3 } else { 4 };
    if !attached {
        assert!(account.authorization().is_none());
        assert_eq!(account.balance(), &10_000_000_000_000_000_000u64.into());
        assert_eq!(account.nonce(), &0.into());
        return;
    }
    assert_eq!(account.nonce(), &1.into());
    let auth = account.authorization().unwrap();
    assert_eq!(auth.contract.value, hash(&data[format!("{role}_auth")]).0);
    assert_eq!(auth.contract.value, hash(&expected["auth"]).0);
    let store = trees
        .contracts
        .lookup_with_code(auth.contract.value, Default::default())
        .unwrap()
        .unwrap()
        .0
        .store
        .unwrap()
        .contents()
        .unwrap();
    let counter = index.saturating_sub(4);
    assert_eq!(expected["counter"], counter);
    assert_eq!(
        ae_vm_fate::encoding::decode(&store[&vec![0, 1]], Default::default()).unwrap(),
        Value::Integer(counter.into())
    );
}

fn verify_envelope(
    db: &Database,
    row: &J,
    step: &J,
    data: &J,
    signed: &SignedTransaction<Transaction>,
    network: &ae_protocol::NetworkProfile,
    remote: &J,
) {
    let view = db.view().unwrap();
    let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
    let index = step["index"].as_u64().unwrap();
    let tx = signed.transaction();
    assert_eq!(step["height"], row["height"]);
    assert_eq!(signed.hash(), hash(&step["tx_hash"]));
    assert_eq!(tx.layers().len(), if index <= 4 { 0 } else { 3 });
    assert_eq!(signed.signatures().len(), usize::from(index <= 4));
    let owner = AccountPublicKey(hash(&data["owner"]).0);
    let sponsor = AccountPublicKey(hash(&data["sponsor"]).0);
    assert_ne!(owner, sponsor);
    let mut expected = BTreeMap::new();
    if index <= 2 {
        let TransactionLeaf::Spend(spend) = tx.leaf() else {
            panic!("funding")
        };
        let who = if index == 1 { owner } else { sponsor };
        let before = view
            .trees(hash(&row["previous"]), Default::default())
            .unwrap();
        assert!(before.accounts.lookup(who).unwrap().is_none());
        assert_eq!(spend.sender().0, hash(&data["funder"]).0);
        assert_eq!(spend.recipient().value, who.0);
        assert_eq!(spend.nonce(), &(57 + index).into());
        assert_eq!(spend.amount(), &10_000_000_000_000_000_000u64.into());
        assert_eq!(spend.fee(), &1_000_000_000_000u64.into());
    } else {
        let n = (index - 3) as usize;
        let original = &remote["history"][n / 2];
        let wire = bytes(&original["signed"][n % 2]);
        assert_eq!(step["gas"], original["gas"][n % 2]);
        if index <= 4 {
            let TransactionLeaf::GaAttach(attach) = tx.leaf() else {
                panic!("attach")
            };
            let who = if index == 3 { owner } else { sponsor };
            assert_eq!(attach.owner(), who);
            let old = SignedTransaction::<Transaction>::decode(&wire).unwrap();
            assert_eq!(old.transaction().encode(), tx.encode());
            let negative = &data["invalid"][n];
            assert_eq!(old.hash(), hash(&negative["original"]));
            assert_eq!(signed.hash(), hash(&negative["derived"]));
            assert_eq!(negative["error"], "signature_check_failed");
            assert_eq!(view.location(old.hash()).unwrap(), None);
            assert!(
                old.verify_signers(
                    &[who],
                    &ae_protocol::NetworkProfile::mainnet(),
                    Protocol::Ceres,
                    false
                )
                .is_ok()
            );
            assert!(matches!(
                old.verify_signers(&[who], network, Protocol::Ceres, false),
                Err(ae_tx::Error::SignatureVerificationFailed)
            ));
            signed
                .verify_signers(&[who], network, Protocol::Ceres, false)
                .unwrap();
            let contract = contract_id(who, Nonce::Number(attach.nonce())).0;
            expected.insert(contract, (call_id(who.0, attach.nonce(), contract), None));
        } else {
            assert_eq!(wire, signed.encode());
            let (payer, actor) = if index == 5 {
                (owner, sponsor)
            } else {
                (sponsor, owner)
            };
            let mut current = tx.view();
            for account in [payer, actor] {
                let layer = current.layer().unwrap();
                let Wrapper::GaMeta(meta) = layer.wrapper() else {
                    panic!("authorization")
                };
                assert_eq!(meta.account, account);
                assert!(layer.inner_signatures().is_empty());
                assert_eq!(meta.gas, 50_000.into());
                assert_eq!(
                    meta.auth_data,
                    ae_vm_fate::abi::create_calldata(
                        b"authorize",
                        vec![Value::Integer((index - 4).into())],
                        Default::default()
                    )
                    .unwrap()
                );
                current = current.inner().unwrap();
                let mut domain = network.network_id().to_vec();
                domain.extend(current.encode());
                let digest = ae_crypto::blake2b_256(&meta.serialize_auth_data(&domain));
                let auth = trees
                    .accounts
                    .lookup(account)
                    .unwrap()
                    .unwrap()
                    .authorization()
                    .unwrap()
                    .contract
                    .value;
                let store = trees
                    .contracts
                    .lookup_with_code(auth, Default::default())
                    .unwrap()
                    .unwrap()
                    .0
                    .store
                    .unwrap()
                    .contents()
                    .unwrap();
                generalized::check_hash_slot(&store[&vec![0, 2]], digest);
                let id = ga_call_id(meta.auth_id().0, auth);
                assert!(expected.insert(account.0, (id, Some(meta))).is_none());
                if account == payer {
                    let layer = current.layer().unwrap();
                    let Wrapper::PayingFor(payment) = layer.wrapper() else {
                        panic!("sponsorship")
                    };
                    assert!(layer.inner_signatures().is_empty());
                    assert_eq!(payment.payer, payer);
                    assert_eq!(payment.nonce, 0.into());
                    current = current.inner().unwrap();
                } else {
                    assert_eq!(current.origin().unwrap(), actor);
                    assert_eq!(current.leaf().nonce(), &0.into());
                    let target = hash(&data[if index == 5 { "child" } else { "parent" }]);
                    if index <= 6 {
                        assert_eq!(current.kind(), TransactionKind::ContractCreate);
                        assert_eq!(contract_id(actor, Nonce::Hash(meta.auth_id().0)), target);
                    } else {
                        assert_eq!(current.kind(), TransactionKind::ContractCall);
                    }
                    let id = ga_call_id(meta.auth_id().0, target.0);
                    assert!(expected.insert(target.0, (id, None)).is_none());
                }
            }
        }
    }
    let mut gas_fee = BigInt::ZERO;
    for receipt in step["calls"].as_array().unwrap() {
        let key = bytes(&receipt["key"]);
        let prefix: [u8; 32] = key[..32].try_into().unwrap();
        let (id, meta) = expected.remove(&prefix).unwrap();
        assert_eq!(key[32..], id.0);
        let call = trees.calls.lookup(&prefix, id.0).unwrap().unwrap();
        generalized::historical_receipt(db, row, receipt, &call, meta);
        let result = match (index, meta.is_some()) {
            (9 | 11, false) => ReturnType::Revert,
            (17, false) => ReturnType::Error,
            _ => ReturnType::Ok,
        };
        assert_eq!(call.return_type, result);
        gas_fee += BigInt::from_bytes_be(Sign::Plus, call.gas_used.as_bytes())
            * BigInt::from_bytes_be(Sign::Plus, call.gas_price.as_bytes());
    }
    assert!(expected.is_empty());
    let fee = transactions::accounting::deep_fee(tx.view(), &trees).unwrap();
    assert_eq!(fee, integer(&step["deep_fee"]));
    assert_eq!(gas_fee, integer(&step["gas_fee"]));
    assert_eq!(fee + gas_fee, integer(&step["charge"]));
    assert_eq!(
        transactions::accounting::used_gas(
            tx.view(),
            &number(&row["height"]),
            Protocol::Ceres,
            &trees
        )
        .unwrap(),
        integer(&step["gas"])
    );
    if index > 4 {
        // The native GA call tuple cannot wrap paying_for_tx. Both raw
        // authorizations and the underlying receipt are still accessible.
        ga_nested::mined_info(db, signed, Err(Error::InvalidObject));
    }
}

fn verify_tail(db: &Database, input: &J, network: &ae_protocol::NetworkProfile) {
    let rows = input["blocks"].as_array().unwrap();
    let data = &input["two_ga"];
    let remote: J = serde_json::from_str(include_str!(
        "../../../ae-execution/tests/fixtures/ceres_ga_remote.json"
    ))
    .unwrap();
    assert_eq!(network.network_id(), b"ae_rust_minerva");
    let mut steps = data["steps"].as_array().unwrap().iter();
    assert_eq!(steps.len(), 20);
    let mut gas = BigInt::ZERO;
    let mut receipts = 0;
    let view = db.view().unwrap();
    for row in &rows[ANCHOR + 1..] {
        let Block::Micro(micro) = block(row) else {
            let height = row["height"].as_u64().unwrap();
            if height <= 570 {
                let expected = match height {
                    568 => (34_080, 0),
                    569 => (1_496_481, 14),
                    570 => (4_556_459, 36),
                    _ => unreachable!(),
                };
                assert_eq!((gas, receipts), (BigInt::from(expected.0), expected.1));
                gas = BigInt::ZERO;
                receipts = 0;
            }
            continue;
        };
        let step = steps.next().unwrap();
        assert_eq!(row["hash"], step["hash"]);
        let [signed] = micro.transactions.as_slice() else {
            panic!("one transaction per micro")
        };
        let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        for role in ["owner", "sponsor"] {
            inspect_account(&trees, step, data, role);
        }
        verify_envelope(db, row, step, data, signed, network, &remote);
        receipts += step["calls"].as_array().unwrap().len();
        assert_eq!(entries(trees.calls.tree()).len(), receipts);
        gas += integer(&step["gas"]);
    }
    assert!(steps.next().is_none());
    generalized::generations(db, rows, data, &[568, 569, 570]);
    for (i, reward) in data["rewards"].as_array().unwrap().iter().enumerate() {
        let height = 568 + i as u64;
        assert_eq!(reward["fraud"], json!([false, false]));
        assert_eq!(
            number(&reward["coinbase"]),
            ae_protocol::coinbase::mining_reward(&height.into())
        );
        let keys = reward["keys"].as_array().unwrap();
        assert_eq!(keys.len(), 4);
        for (offset, key) in keys.iter().enumerate() {
            let id = hash(key);
            assert_eq!(
                view.canonical_key(height - 1 + offset as u64).unwrap(),
                Some(id)
            );
            assert!(!view.require_record(id).unwrap().fraud);
            if offset < 2 {
                let Block::Key(header) = view.require_block(id).unwrap() else {
                    panic!("reward key")
                };
                assert_eq!(
                    header.beneficiary,
                    hash(&reward[if offset == 0 { "first" } else { "second" }]).0
                );
            }
        }
    }
}

fn check_restored(db: &Database, input: &J, last: usize) {
    let row = &input["blocks"][last];
    let trees = db
        .view()
        .unwrap()
        .trees(hash(&row["hash"]), Default::default())
        .unwrap();
    snapshot(&trees, &row["snapshot"]);
    let data = &input["two_ga"];
    if last == ANCHOR {
        for role in ["owner", "sponsor"] {
            assert!(
                trees
                    .accounts
                    .lookup(AccountPublicKey(hash(&data[role]).0))
                    .unwrap()
                    .is_none()
            );
        }
    } else if row["kind"] == "micro" {
        let step = data["steps"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["hash"] == row["hash"])
            .unwrap();
        for role in ["owner", "sponsor"] {
            inspect_account(&trees, step, data, role);
        }
    } else {
        assert!(trees.calls.tree().root_hash().is_none());
    }
}

async fn check_http(chain: &(Lab, Specification, J)) {
    let (lab, spec, input) = chain;
    let (open, settings) = prepared(lab, Protocol::Ceres, spec);
    let db = open.configured().chain().database().clone();
    let status = db.view().unwrap().status();
    assert_eq!(status.tip, Some(hash(&input["blocks"][TIP]["hash"])));
    let mut running = open.launch(settings, || Ok(Default::default())).unwrap();
    let outcome = AssertUnwindSafe(async {
        let mut handle = running.handle();
        ready(&mut handle).await;
        assert!(handle.connections().is_none());
        let mut cases = Vec::new();
        for step in input["two_ga"]["steps"].as_array().unwrap() {
            let id = api::encode(ApiType::TxHash, &bytes(&step["tx_hash"]));
            // aehttp_dispatch_ext catches the illegal nested tuple and
            // reports a server error, even for a successful leaf call.
            let expected = match step["index"].as_u64().unwrap() {
                1 | 2 => (400, json!({"reason":"Tx has no info"})),
                3 | 4 => (200, json!({"call_info":step["calls"][0]["public"]})),
                5..=20 => (500, json!({"reason":"Internal server error"})),
                _ => panic!("unexpected step"),
            };
            cases.push((format!("transactions/{id}/info"), expected));
        }
        assert_eq!(cases.len(), 20);
        ga_client::check_cases(&mut running, &cases).await
    })
    .catch_unwind()
    .await;
    let exit = within(running.shutdown()).await.unwrap();
    assert!(exit.status().joined && exit.status().failure.is_none());
    ga_client::joined(outcome.unwrap_or_else(|e| std::panic::resume_unwind(e)));
    assert_eq!(db.view().unwrap().status(), status);
}

async fn run(profile: usize) {
    let chain = Box::pin(replay_phases(
        fixture(),
        Protocol::Ceres,
        profile,
        None,
        false,
    ))
    .await;
    let child = format!("{}::open_stage", module_path!().split_once("::").unwrap().1);
    // First read the complete chain in a fresh process. Then restore the
    // paid history after rolling back a grant, a failed call, and funding.
    for (stage, cut) in [None, Some(832), Some(642), Some(ANCHOR)]
        .into_iter()
        .enumerate()
    {
        if let Some(boundary) = cut {
            Box::pin(minerva_rollback::replay_suffix(
                &chain,
                Protocol::Ceres,
                boundary,
                0,
                check_restored,
            ))
            .await;
        }
        if stage == 0 || cut == Some(ANCHOR) {
            Box::pin(check_http(&chain)).await;
        }
        let status = restart_child::run_stage(&chain.0, &child, [profile, TIP, stage], stage);
        assert_eq!(status.tip, Some(hash(&chain.2["blocks"][TIP]["hash"])));
        let (reopened, _) = prepared(&chain.0, Protocol::Ceres, &chain.1);
        assert_eq!(
            reopened
                .configured()
                .chain()
                .database()
                .view()
                .unwrap()
                .status(),
            status
        );
    }
}

#[test]
#[ignore = "fresh reader invoked by the two-account Ceres controller"]
fn open_stage() {
    let (lab, [profile, last, stage]) = restart_child::open();
    assert_eq!(last, TIP);
    let input = fixture();
    let spec = profile::specification(&input["fate_profiles"][profile]);
    let (opened, _) = prepared(&lab, Protocol::Ceres, &spec);
    let chain = opened.configured().chain();
    let db = chain.database();
    assert_eq!(db.events().info().records, 0);
    let rows = input["blocks"].as_array().unwrap();
    minerva_rollback::check_history(db, rows, 1, last, &[]);
    verify_tail(db, &input, chain.settings().profile());
    let status = db.view().unwrap().status();
    let marker = lab.0.join(format!("checked-{stage}"));
    assert!(!marker.exists());
    std::fs::write(marker, status.encode()).unwrap();
}

#[tokio::test]
async fn two_ga_sponsorship_replays_and_recovers_profile_0() {
    run(0).await;
}

#[tokio::test]
async fn two_ga_sponsorship_replays_and_recovers_profile_1() {
    run(1).await;
}
