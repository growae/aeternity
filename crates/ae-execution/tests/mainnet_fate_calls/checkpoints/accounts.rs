use super::*;
#[path = "accounts/continuity.rs"]
mod continuity;
#[path = "accounts/mixed.rs"]
mod mixed;
use ae_types::Signature;
use batch::{Failure, Options, Rejection};

// Only the observed participants are materialized. When blocks are skipped,
// refresh their balances and nonces from the next parent. Authorization must
// already have been installed by a signed attachment. Contracts and their
// stores are carried throughout, including proposals that were revoked.
fn refresh(state: &mut Trees, step: &J) {
    for pair in step["opening"].as_array().unwrap() {
        let id = AccountPublicKey(key(&pair["key"]));
        let account = Account::deserialize(id, &bytes(&pair["value"])).unwrap();
        let previous = state.accounts.lookup(id).unwrap();
        assert_eq!(
            account.authorization(),
            previous.as_ref().and_then(Account::authorization)
        );
        state.accounts.enter(&account).unwrap();
    }
    assert_eq!(state.roots().hash().0, key(&step["before"]));
}

fn body(case: &J) -> Vec<SignedTransaction<Transaction>> {
    let ctx = &case["context"];
    let step = &case["step"];
    let decode = |v: &J| Header::decode(&bytes(v), HeaderMode::ProofOfWork).unwrap();
    let opening = decode(&case["opening_key"]);
    let parent = decode(&case["parent"]);
    let header = decode(&step["header"]);
    let (Header::Key(k), Header::Micro(m)) = (&opening, &header) else {
        panic!("wrong block type")
    };
    assert_eq!(opening.hash().unwrap().0, key(&ctx["key_hash"]));
    assert_eq!(k.beneficiary, key(&ctx["beneficiary"]));
    assert_eq!(k.common.height, ctx["height"].as_u64().unwrap());
    assert_eq!(
        u64::from(k.common.version),
        ctx["protocol"].as_u64().unwrap()
    );
    assert_eq!(m.common.previous_key_hash, opening.hash().unwrap().0);
    assert_eq!(m.common.previous_hash, parent.hash().unwrap().0);
    if let Header::Micro(p) = parent {
        assert_eq!(p.common.previous_key_hash, m.common.previous_key_hash);
    } else {
        assert_eq!(parent, opening);
    }
    assert_eq!(m.common.height, k.common.height);
    assert_eq!(m.common.version, k.common.version);
    assert_eq!(m.time, ctx["time"].as_u64().unwrap());
    assert_eq!(
        header.hash().unwrap().0.as_slice(),
        api::decode_as(ApiType::MicroBlockHash, step["hash"].as_str().unwrap()).unwrap()
    );
    assert!(ae_crypto::verify_ed25519(
        &AccountPublicKey(k.miner),
        &header.signature_bytes().unwrap(),
        &Signature(m.signature)
    ));
    let signed = decode_body(step, m);
    let hashes = step["hashes"].as_array().unwrap();
    assert_eq!(signed.len(), hashes.len());
    for (s, hash) in signed.iter().zip(hashes) {
        assert_eq!(
            s.hash().0.as_slice(),
            api::decode_as(ApiType::TxHash, hash.as_str().unwrap()).unwrap()
        );
    }
    signed
}

fn empty() -> Trees {
    Trees {
        accounts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        contracts: Default::default(),
        oracles: Default::default(),
        names: Default::default(),
    }
}

fn run_step(state: &mut Trees, case: &J, profile: &J) {
    let step = &case["step"];
    let signed = body(case);
    refresh(state, step);
    let mut rendered = step.clone();
    let mut info = step["info"]
        .get("ga_info")
        .unwrap_or(&step["info"]["call_info"])
        .clone();
    let call = &step["calls"][0];
    info["serialized"] = call[1].clone();
    info["index"] = step["index"].clone();
    rendered["calls"] = json!([info]);
    let mut writes = step.clone();
    writes["calls"] = json!([{"key":call[0],"value":call[1]}]);
    writes["state_root"] = step["state"].clone();
    let expected = sponsored::apply_changes(&snapshot(state), &writes);
    check_batch(
        state,
        &case["context"],
        profile,
        &signed,
        &rendered,
        expected,
    );
}

fn check_changes(
    state: &mut Trees,
    case: &J,
    profile: &J,
    signed: &[SignedTransaction<Transaction>],
) {
    let step = &case["step"];
    let mut writes = step.clone();
    writes["calls"] = J::Array(
        step["calls"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| json!({"key":r["key"],"value":r["serialized"]}))
            .collect(),
    );
    let expected = sponsored::apply_changes(&snapshot(state), &writes);
    check_batch(state, &case["context"], profile, signed, step, expected);
}

fn check_batch(
    state: &mut Trees,
    context: &J,
    profile: &J,
    signed: &[SignedTransaction<Transaction>],
    step: &J,
    expected: J,
) {
    with_config(context, profile, |ctx, cfg| {
        let limit = step["gas"]
            .as_array()
            .unwrap()
            .iter()
            .map(|x| x.as_u64().unwrap())
            .sum::<u64>();
        let mut candidate = state.clone();
        let opts = Options {
            gas_limit: Some((limit - 1).into()),
            tx_events: true,
            ..Default::default()
        };
        let result = batch::apply(signed, &mut candidate, ctx, &cfg, &opts).unwrap();
        let last = signed.len() - 1;
        assert!(
            matches!(result.rejected.as_slice(),[(index,Rejection::Failure(Failure::GasLimitExceeded))] if *index==last)
        );
        assert_eq!(result.accepted.len(), last);
        assert_eq!(candidate.roots().hash().0, key(&step["partial"]));
        let events = result
            .events
            .iter()
            .map(historical_event::event)
            .collect::<Vec<_>>();
        assert_eq!(events.len() as u64, step["prefix_events"].as_u64().unwrap());
        assert_eq!(events, step["events"].as_array().unwrap()[..events.len()]);
        execute_step(
            state,
            ctx,
            &cfg,
            signed,
            step,
            0,
            crate::historical_state::roots,
        );
        assert_eq!(snapshot(state), expected);
        transactions::execute_signed(&signed[last], &mut candidate, ctx, &cfg).unwrap();
        assert_eq!(snapshot(&candidate), expected);
    });
}

// These are projected roots from the original implementation, not the
// mainnet state commitments. Each complete signed body matches its header.
#[test]
fn mainnet_iris_and_ceres_attachments_proposals_and_authorized_spends() {
    let cases: Vec<J> =
        serde_json::from_str(include_str!("../../fixtures/mainnet_fate_accounts.json")).unwrap();
    assert_eq!(cases.len(), 49);
    for profile in DATA["profiles"].as_array().unwrap() {
        let mut state = empty();
        let mut height = 0;
        let mut counts = [0; 4];
        for case in &cases {
            let h = case["context"]["height"].as_u64().unwrap();
            assert!(height <= h);
            if height < h {
                state.calls.prune();
                height = h;
            }
            run_step(&mut state, case, profile);
            let kind = match case["step"]["kind"].as_str().unwrap() {
                "GAAttachTx" => 0,
                "PayingForTx" => 1,
                "GAMetaTx" => 2,
                "ContractCallTx" => 3,
                _ => panic!("unexpected transaction"),
            };
            counts[kind] += 1;
        }
        assert_eq!(counts, [10, 10, 19, 10]);
    }
}
