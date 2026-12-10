use super::*;
use ae_tx::{TransactionLeaf, channels::Operation};

#[test]
fn successive_ga_force_progress_matches_native_state_events_receipts_and_fees() {
    let native: J = serde_json::from_str(include_str!(
        "../../fixtures/erlang_channel_ga_force_progress.json"
    ))
    .unwrap();
    let cases = native["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 8);
    let mut count = 0;
    for case in cases {
        let steps = case["steps"].as_array().unwrap();
        assert_eq!(steps.len(), 2);
        let channel: [u8; 32] = hex::decode(case["channel_key"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        let mut trees = initial(&steps[0]);
        for (i, step) in steps.iter().enumerate() {
            assert_eq!(bin(trees.roots().hash().0), *field(&step["before"], "root"));
            assert_eq!(
                entries(trees.calls.tree()),
                *field(&step["before"], "calls")
            );
            let signed = signed(step);
            assert_eq!(signed.encode(), bytes(&step["signed"]));
            assert_eq!(signed.transaction().layers().len(), 1);
            assert!(signed.signatures().is_empty());
            let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
                panic!()
            };
            assert_eq!(tx.nonce(), &0.into());
            assert_eq!(hex::encode(tx.encode()), step["candidate"]);
            let Operation::ForceProgress { payload, round, .. } = tx.operation() else {
                panic!()
            };
            assert_eq!(payload.is_empty(), i == 1);
            assert_eq!(round, &(i as u64 + 3).into());
            if i == 0 {
                let proof = SignedTransaction::<Transaction>::decode(payload).unwrap();
                assert_eq!(proof.transaction().layers().len(), 2);
            }
            let receipt = wrapped::execute_profile(
                &signed,
                &mut trees,
                &Context::transaction(50, Protocol::Ceres),
                SignatureLimits::default(),
                &native["profile"],
            )
            .unwrap();
            assert_eq!(compare(step, &trees, &receipt), None);
            let actual = trees.channels.lookup(channel).unwrap().unwrap();
            let expected = ae_state::channels::Channel::deserialize(
                channel,
                &hex::decode(step["channel"].as_str().unwrap()).unwrap(),
            )
            .unwrap();
            assert_eq!(actual, expected);
            assert_eq!(actual.round, (i as u64 + 3).into());
            assert_eq!(actual.solo_round, 3.into());
            let call_id = hex::decode(step["call_id"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap();
            let call = trees
                .calls
                .lookup(&signed.hash().0, call_id)
                .unwrap()
                .unwrap();
            assert_eq!(hex::encode(call.serialize().unwrap()), step["call"]);
            assert_eq!(call.return_type, ae_state::calls::ReturnType::Ok);
            assert_eq!(call.gas_used, 66.into());
            count += 1;
        }
    }
    assert_eq!(count, 16);
}
