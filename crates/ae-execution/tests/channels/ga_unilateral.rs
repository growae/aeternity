use super::*;
use ae_tx::CanonicalTransaction;

#[test]
fn ga_snapshot_close_slash_settle_match_native_state_calls_events_and_gas() {
    let native: J = serde_json::from_str(include_str!(
        "../fixtures/erlang_channel_ga_unilateral.json"
    ))
    .unwrap();
    compare_sequences(&native);
}

pub(super) fn compare_sequences(native: &J) {
    let cases = native["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 8);
    let mut count = 0;
    for case in cases {
        let steps = case["steps"].as_array().unwrap();
        assert_eq!(steps.len(), 4);
        let channel: [u8; 32] = hex::decode(case["channel_key"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        let mut trees = initial(&steps[0]);
        for row in steps {
            if row["prune_before"] == true {
                trees.calls = Default::default();
            }
            assert_eq!(bin(trees.roots().hash().0), *field(&row["before"], "root"));
            assert_eq!(entries(trees.calls.tree()), *field(&row["before"], "calls"));
            let signed = SignedTransaction::<Transaction>::decode(&bytes(&row["signed"])).unwrap();
            assert_eq!(signed.encode(), bytes(&row["signed"]));
            assert_eq!(signed.transaction().layers().len(), 1);
            assert_eq!(signed.transaction().leaf().nonce(), &0.into());
            assert_eq!(
                hex::encode(signed.transaction().leaf().encode()),
                row["candidate"]
            );
            let context = Context::transaction(row["height"].as_u64().unwrap(), Protocol::Ceres);
            let receipt = wrapped::execute_profile(
                &signed,
                &mut trees,
                &context,
                SignatureLimits::default(),
                &native["profile"],
            )
            .unwrap();
            assert_eq!(force_progress::compare(row, &trees, &receipt), None);
            let actual = trees.channels.lookup(channel).unwrap();
            if row["channel"].is_null() {
                assert_eq!(row["name"], "settle");
                assert!(actual.is_none());
            } else {
                let expected = ae_state::channels::Channel::deserialize(
                    channel,
                    &hex::decode(row["channel"]["bytes"].as_str().unwrap()).unwrap(),
                )
                .unwrap();
                assert_eq!(actual, Some(expected));
            }
            let ae_tx::Wrapper::GaMeta(meta) = signed.transaction().layers()[0].wrapper() else {
                panic!()
            };
            let call_id = hex::decode(row["auth_call_id"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap();
            let call = trees
                .calls
                .lookup(&meta.account.0, call_id)
                .unwrap()
                .unwrap();
            assert_eq!(hex::encode(call.serialize().unwrap()), row["auth_call"]);
            assert_eq!(call.return_type, ae_state::calls::ReturnType::Ok);
            assert_eq!(call.height, row["height"].as_u64().unwrap().into());
            assert_eq!(
                call.gas_used,
                row["auth_call_client"]["gas_used"].as_u64().unwrap().into()
            );
            if row["name"] == "force" {
                let ae_tx::TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
                    panic!()
                };
                let ae_tx::channels::Operation::ForceProgress { payload, round, .. } =
                    tx.operation()
                else {
                    panic!()
                };
                assert!(payload.is_empty());
                assert_eq!(round, &row["round"].as_u64().unwrap().into());
                let call_id = hex::decode(row["call_id"].as_str().unwrap())
                    .unwrap()
                    .try_into()
                    .unwrap();
                assert_eq!(
                    call_id,
                    ae_state::calls::ga_call_id(meta.auth_id().0, signed.hash().0).0
                );
                let call = trees
                    .calls
                    .lookup(&signed.hash().0, call_id)
                    .unwrap()
                    .unwrap();
                assert_eq!(hex::encode(call.serialize().unwrap()), row["call"]);
                assert_eq!(call.return_type, ae_state::calls::ReturnType::Ok);
                assert_eq!(call.gas_used, 66.into());
            }
            count += 1;
        }
    }
    assert_eq!(count, 32);
}
