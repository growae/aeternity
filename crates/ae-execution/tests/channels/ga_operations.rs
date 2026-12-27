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

#[test]
fn mixed_ga_channels_keep_native_fees_and_state_across_forks() {
    use TransactionKind::*;
    use ae_execution::{channels::channel_key, transactions::accounting};
    use ae_tx::Wrapper;
    use ae_types::{Id, IdTag};
    use num_bigint::BigInt;

    let native = unpack(include_str!("../fixtures/erlang_channel_ga_forks.json"));
    let cases = native.as_array().unwrap();
    assert_eq!(cases.len(), 4);
    for (case, (owner, version)) in cases.iter().zip([(1usize, 2u8), (2, 2), (1, 3), (2, 3)]) {
        assert_eq!(case["ga_owner"], owner);
        let peers =
            [0, 1].map(|i: usize| AccountPublicKey(bytes(&case["peers"][i]).try_into().unwrap()));
        let key: [u8; 32] = bytes(&case["channel_key"]).try_into().unwrap();
        let mut trees = initial(case);
        let mut contracts = None;
        let steps = case["steps"].as_array().unwrap();
        let operations = [
            ChannelCreate,
            ChannelDeposit,
            ChannelDeposit,
            ChannelSetDelegates,
            ChannelWithdraw,
            ChannelCloseMutual,
        ];
        assert_eq!(steps.len(), operations.len());
        for (i, (row, kind)) in steps.iter().zip(operations).enumerate() {
            // As in aect_call_state_tree:prune_without_backend/1 only calls
            // expire. Each operation consumes the preceding Rust state.
            trees.calls = Default::default();
            assert_eq!(bin(trees.roots().hash().0), row["before_root"]);
            let raw = bytes(&row["signed"]);
            let signed = SignedTransaction::<Transaction>::decode(&raw).unwrap();
            assert_eq!(signed.encode(), raw);
            let tx = signed.transaction().view();
            assert_eq!(tx.leaf().kind(), kind);
            assert_eq!(tx.layers().len(), 1);
            assert_eq!(channel_key(&signed).unwrap(), key);
            let Wrapper::GaMeta(meta) = tx.layer().unwrap().wrapper() else {
                panic!()
            };
            assert_eq!(meta.account, peers[owner - 1]);
            assert_eq!(
                tx.declared_deep_fee().to_u64().unwrap(),
                row["declared_deep_fee"]
            );
            assert!(matches!(
                accounting::inner_transaction_succeeded(meta, &trees),
                Err(accounting::Error::MissingCall { namespace, .. }) if namespace == meta.account.0
            ));
            let protocol = Protocol::try_from(row["protocol"].as_u64().unwrap() as u32).unwrap();
            assert_eq!(
                protocol,
                match (version, i) {
                    (2, 0) => Protocol::Fortuna,
                    (2, 1 | 2) => Protocol::Lima,
                    (_, 5) => Protocol::Ceres,
                    _ => Protocol::Iris,
                }
            );
            let height = row["height"].as_u64().unwrap();
            let context = Context::transaction(height, protocol);
            let previous = trees.channels.lookup(key).unwrap();
            let receipt = wrapped::run(&signed, &mut trees, &context)
                .unwrap_or_else(|e| panic!("owner {owner} v{version} step {i} {e:?}"));

            // A duplicate deposit fails in both sequences. Updating delegates
            // at Iris also fails for the retained Fortuna channel (shared IDs).
            let accepted = accounting::inner_transaction_succeeded(meta, &trees).unwrap();
            assert_eq!(accepted, row["accepted"]);
            assert_eq!(accepted, i != 2 && !(i == 3 && version == 2));
            assert_eq!(
                accounting::deep_fee(tx, &trees).unwrap(),
                BigInt::from(row["deep_fee"].as_u64().unwrap())
            );
            let gas = row["gas"].as_u64().unwrap();
            assert_eq!(receipt.gas, gas.into());
            assert_eq!(
                accounting::used_gas(tx, &height.into(), protocol, &trees).unwrap(),
                BigInt::from(gas)
            );
            assert!(receipt.context.ga_authenticated.is_empty());
            assert!(receipt.context.ga_nonces.is_empty());
            assert_eq!(entries(trees.calls.tree()), row["calls"]);
            let actual = snapshot(&trees, &receipt, Some(&signed));
            for name in ["root", "channels", "events", "context", "payer"] {
                assert_eq!(
                    normalize(field(&actual, name)),
                    normalize(&row[name]),
                    "owner {owner} v{version} step {i} {name}"
                );
            }
            for (j, peer) in peers.iter().enumerate() {
                let account = trees.accounts.lookup(*peer).unwrap().unwrap();
                assert_eq!(number(account.balance())[1], row["accounts"][j][0]);
                assert_eq!(account.nonce().to_u64().unwrap(), row["accounts"][j][1]);
            }

            let current = trees.channels.lookup(key).unwrap();
            if !accepted {
                assert_eq!(current, previous);
            }
            if kind == ChannelCloseMutual {
                assert!(current.is_none());
            } else {
                let channel = current.unwrap();
                assert_eq!(channel.peers(), peers);
                assert_eq!(channel.object_version, version);
                if kind == ChannelCreate {
                    let id = Id::new(IdTag::Account, meta.account.0);
                    let auth = channel.authorization(id).unwrap().unwrap();
                    let store = |key| trees.contracts.read_store(key).unwrap().contents().unwrap();
                    assert_eq!(
                        store(channel.auth_store_key(id).0),
                        store(auth.contract.value)
                    );
                    contracts = trees.contracts.root_hash();
                }
            }
            // These authorization contracts do not mutate storage. Both the
            // original and the channel copy survive the final mutual close.
            assert_eq!(trees.contracts.root_hash(), contracts);
        }
    }
}
