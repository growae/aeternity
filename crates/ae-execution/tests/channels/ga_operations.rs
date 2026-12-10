use super::*;

#[test]
fn generalized_channel_sequences_match_native_state_events_calls_and_gas() {
    let native: J = serde_json::from_str(include_str!(
        "../fixtures/erlang_channel_ga_operations.json"
    ))
    .unwrap();
    let cases = native["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 4);
    let mut count = 0;
    for case in cases {
        let steps = case["steps"].as_array().unwrap();
        assert_eq!(steps.len(), 6);
        let channel: [u8; 32] = bytes(&case["channel_key"]).try_into().unwrap();
        let mut trees = initial(&steps[0]);
        for (index, row) in steps.iter().enumerate() {
            // Original prune_without_backend models a fresh call tree at each
            // synthetic generation boundary; the remaining state is retained.
            trees.calls = Default::default();
            assert_eq!(bin(trees.roots().hash().0), *field(&row["before"], "root"));
            for (name, entries) in [
                ("accounts", entries(trees.accounts.tree())),
                ("contracts", entries(trees.contracts.tree())),
                ("channels", entries(trees.channels.tree())),
                ("calls", entries(trees.calls.tree())),
            ] {
                assert_eq!(entries, *field(&row["before"], name));
            }
            let raw = bytes(&row["signed"]);
            let signed = SignedTransaction::<Transaction>::decode(&raw).unwrap();
            assert_eq!(signed.encode(), raw);
            assert_eq!(signed.transaction().leaf().nonce(), &0.into());
            assert_eq!(signed.transaction().layers().len(), 2);
            let context = Context::transaction(50, Protocol::Ceres);
            let receipt = wrapped::execute_profile(
                &signed,
                &mut trees,
                &context,
                SignatureLimits::default(),
                &native["profile"],
            )
            .unwrap();
            let expected = &row["result"]["value"][1];
            assert_eq!(row["result"]["kind"], "ok");
            assert_eq!(expected[0], atom("ok"));
            let actual = snapshot(&trees, &receipt, Some(&signed));
            for key in [
                "root",
                "accounts",
                "channels",
                "contracts",
                "events",
                "context",
                "payer",
            ] {
                assert_eq!(
                    normalize(field(&actual, key)),
                    normalize(field(&expected[1], key)),
                    "case {}/{} step {index} {key}",
                    case["initiator_abi"],
                    case["responder_abi"]
                );
            }
            assert_eq!(entries(trees.calls.tree()), *field(&expected[1], "calls"));
            assert_eq!(number(&receipt.gas), expected[2]);
            let ids: std::collections::BTreeSet<_> = field(&expected[1], "ga_auth_ids")[1]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| AccountPublicKey(bytes(v).try_into().unwrap()))
                .collect();
            assert_eq!(receipt.context.ga_authenticated, ids);
            for pair in field(&expected[1], "ga_nonces")[1].as_array().unwrap() {
                let key = AccountPublicKey(bytes(&pair[1][0]).try_into().unwrap());
                let actual = receipt
                    .context
                    .ga_nonces
                    .get(&key)
                    .map(|n| tuple(vec![atom("value"), bin(n)]))
                    .unwrap_or(atom("none"));
                assert_eq!(actual, pair[1][1]);
            }
            let current = trees.channels.lookup(channel).unwrap();
            if index == 5 {
                assert!(current.is_none());
            } else {
                let current = current.unwrap();
                assert_eq!(current.round, (index as u64 + 1).into());
                assert_eq!(
                    current.channel_amount,
                    (3_000_000_000_000_000u64 + [0, 17, 36, 31, 24][index]).into()
                );
            }
            count += 1;
        }
    }
    assert_eq!(count, 24);
}
