use super::*;
use ae_codec::headers::MicroHeader;
use transactions::batch::{Failure, apply_micro};

fn open_parent(row: &J, witness: &J, micro: &MicroHeader) -> Trees {
    let header = Header::decode(&bytes(&row["public_key"]), HeaderMode::ProofOfWork).unwrap();
    let Header::Key(key_header) = header else {
        panic!("expected key header")
    };
    let commitment = if let Some(parent) = witness.get("parent") {
        let header = Header::decode(&bytes(parent), HeaderMode::ProofOfWork).unwrap();
        assert_eq!(header.hash().unwrap().0, micro.common.previous_hash);
        let message = header.signature_bytes().unwrap();
        let Header::Micro(previous) = header else {
            panic!("expected previous microblock")
        };
        assert_eq!(previous.common.height, micro.common.height);
        assert_eq!(previous.common.version, micro.common.version);
        assert_eq!(
            previous.common.previous_key_hash,
            micro.common.previous_key_hash
        );
        assert!(ae_crypto::verify_ed25519(
            &AccountPublicKey(key_header.miner),
            &message,
            &ae_types::Signature(previous.signature)
        ));
        previous.common.state_hash
    } else {
        assert_eq!(micro.common.previous_hash, micro.common.previous_key_hash);
        assert_eq!(witness["prior_fees"], 0);
        key_header.common.state_hash
    };
    historical_state::open(witness, commitment)
}

fn replay(row: &J, observed: &J, witness: &J, profiles: &[&J]) -> usize {
    let steps = row["steps"].as_array().unwrap();
    let body: Vec<_> = steps.iter().map(decode_signed).collect();
    let micro = check_headers(row, &body);
    let parent = open_parent(row, witness, &micro);
    let before = historical_state::roots(&parent);
    let gas = observed["gas"].as_u64().unwrap();
    let fees = observed["fees"].as_u64().unwrap();
    let prior = witness["prior_fees"].as_u64().unwrap();
    for &profile in profiles {
        configured(row, profile, |ctx, cfg| {
            let mut state = parent.clone();
            let err = apply_micro(&body, &mut state, ctx, cfg, (gas - 1).into(), prior.into())
                .unwrap_err();
            assert_eq!(err.index, body.len() - 1);
            assert!(matches!(err.failure, Failure::GasLimitExceeded));
            assert_eq!(historical_state::roots(&state), before);
            let result =
                apply_micro(&body, &mut state, ctx, cfg, gas.into(), prior.into()).unwrap();
            assert_eq!(result.fees, (prior + fees).into());
            assert_eq!(result.transactions.remaining_gas, Some(0.into()));
            check_effects(&result.transactions, &body, steps, observed);
            assert_eq!(state.roots().hash().0, micro.common.state_hash);
            // The expiry indexes are maintained separately from the signed state hash.
            let (_, names, oracles) = historical_state::roots(&state);
            assert_eq!(
                json!([names, oracles].map(|root| root.map(|h| hex::encode(h.0)))),
                witness["expiry_after"]
            );
            public_accounts(row, &state);
        });
    }
    body.len()
}

#[test]
fn historical_contract_bodies_reproduce_signed_state_from_their_immediate_parent() {
    let witnesses: J =
        serde_json::from_str(include_str!("../fixtures/contract_parent_nodes.json")).unwrap();
    let complete: J =
        serde_json::from_str(include_str!("../fixtures/mainnet_complete_bodies.json")).unwrap();
    let profiles: Vec<_> = DATA["profiles"]
        .as_array()
        .unwrap()
        .iter()
        .chain(complete["profiles"].as_array().unwrap())
        .collect();
    assert_eq!(profiles.len(), 8);
    let earlier = &complete["earlier"];
    let mut checked = Vec::new();
    for (base, observed) in DATA["rows"]
        .as_array()
        .unwrap()
        .iter()
        .zip(complete["rows"].as_array().unwrap())
        .chain([(earlier, earlier)])
    {
        let height = base["height"].as_u64().unwrap();
        if let Some(witness) = witnesses.get(height.to_string()) {
            let row = complete_row(base, observed);
            checked.push((height, replay(&row, observed, witness, &profiles)));
        }
    }
    assert_eq!(witnesses.as_object().unwrap().len(), checked.len());
    assert_eq!(
        checked,
        [
            (4_187, 1),
            (50_233, 2),
            (94_121, 3),
            (164_578, 2),
            (50_229, 2)
        ]
    );
}
