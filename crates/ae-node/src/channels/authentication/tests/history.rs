use super::*;
use ae_chain::channel::{history, report};
use ae_state::calls::{ReturnType, ga_call_id};
use ae_tx::{ChannelTransaction, TransactionLeaf, Wrapper, channels::Operation};

#[tokio::test]
async fn committed_ga_channel_history_omits_absorbed_inner_failures_for_both_vms() {
    let native: J = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_channel_runtime_dual_ga.json"
    ))
    .unwrap();
    for row in native["cases"].as_array().unwrap() {
        let fixture = Fixture::from_row(row, false).await;
        let channel =
            ae_state::channels::Channel::deserialize(fixture.channel, &bytes(&row["channel"]))
                .unwrap();
        let next_round = channel.round.add(&1.into());
        let mut success = None;
        for (round, accepted) in [(next_round.clone(), true), (channel.round.clone(), false)] {
            if !accepted {
                // The fixture reuses authorization data. Native GA call IDs
                // cannot repeat within a generation; a new key clears calls.
                fixture.clock.0.fetch_add(10_000, Ordering::Release);
                fixture.mine(Kind::Key).await;
            }
            let mut tx = Transaction::new(TransactionLeaf::Channel(Box::new(
                ChannelTransaction::new(
                    Operation::Deposit {
                        channel: fixture.channel,
                        from: channel.initiator,
                        amount: 1.into(),
                        state_hash: [31; 32],
                        round,
                    },
                    0.into(),
                    100_000_000_000_000u64.into(),
                    0.into(),
                    Default::default(),
                )
                .unwrap(),
            )));
            for layer in fixture.signed.transaction().layers() {
                let Wrapper::GaMeta(mut meta) = layer.wrapper().clone() else {
                    panic!()
                };
                meta.gas_price = 1_000_000_000u64.into();
                meta.fee = 100_000_000_000_000u64.into();
                meta.gas = 50_000u64.into();
                tx = tx.wrap(Wrapper::GaMeta(meta), vec![]);
            }
            let signed = Arc::new(Signed::new(tx, vec![]));
            {
                let database = fixture.database();
                let view = database.view().unwrap();
                let mut trees = view.trees(fixture.top(), Default::default()).unwrap();
                let height = view.require_header(fixture.top()).unwrap().common().height;
                fixture
                    .node
                    .key_preparation
                    .execution
                    .with_config(|config| {
                        let result = ae_execution::transactions::execute_signed(
                            &signed,
                            &mut trees,
                            &ae_execution::Context::transaction(
                                height,
                                ae_protocol::Protocol::Ceres,
                            ),
                            config,
                        );
                        assert!(
                            result.is_ok(),
                            "ABI {}, accepted {accepted}: {result:?}",
                            row["abi"]
                        );
                    });
            }
            fixture
                .node
                .handle
                .worker_bindings()
                .unwrap()
                .admission
                .current()
                .unwrap()
                .client
                .push(signed.clone(), ae_mempool::pool::Event::Created, false)
                .unwrap()
                .await
                .unwrap();
            fixture.clock.0.fetch_add(10_000, Ordering::Release);
            fixture.mine(Kind::Micro).await;
            let database = fixture.database();
            let view = database.view().unwrap();
            let tip = fixture.top();
            assert_eq!(view.location(signed.hash()).unwrap(), Some(tip));
            let events = view.channel_events(tip).unwrap().unwrap();
            assert_eq!(events.len(), usize::from(accepted));
            let trees = view.trees(tip, Default::default()).unwrap();
            assert_eq!(
                trees
                    .channels
                    .lookup(fixture.channel)
                    .unwrap()
                    .unwrap()
                    .round,
                next_round
            );
            let Wrapper::GaMeta(meta) = signed.transaction().view().layer().unwrap().wrapper()
            else {
                panic!()
            };
            let account = trees.accounts.lookup(meta.account).unwrap().unwrap();
            let call = trees
                .calls
                .lookup(
                    &meta.account.0,
                    ga_call_id(
                        meta.auth_id().0,
                        account.authorization().unwrap().contract.value,
                    )
                    .0,
                )
                .unwrap()
                .unwrap();
            // The outer authorization succeeds even when the inner GA frame
            // absorbs the old-round failure. Its own receipt can remain Ok.
            assert_eq!(call.return_type, ReturnType::Ok);
            let Wrapper::GaMeta(inner) = signed.transaction().layers().iter().find(|layer| {
                matches!(layer.wrapper(), Wrapper::GaMeta(meta) if meta.account == channel.initiator)
            }).unwrap().wrapper() else { panic!() };
            let account = trees.accounts.lookup(inner.account).unwrap().unwrap();
            let call = trees
                .calls
                .lookup(
                    &inner.account.0,
                    ga_call_id(
                        inner.auth_id().0,
                        account.authorization().unwrap().contract.value,
                    )
                    .0,
                )
                .unwrap()
                .unwrap();
            assert_eq!(
                call.return_type,
                if accepted {
                    ReturnType::Ok
                } else {
                    ReturnType::Error
                }
            );
            if accepted {
                success = Some(history::Entry {
                    block: tip,
                    transaction: signed.hash(),
                });
            }
            let expected = success.unwrap();
            let native = history::read(
                &view,
                fixture.channel,
                history::Stop::Block(None),
                Default::default(),
            )
            .unwrap();
            assert_eq!(native.entries.last().unwrap().transaction, signed.hash());
            let actual = history::read_committed(
                &view,
                fixture.channel,
                history::Stop::Block(None),
                Default::default(),
            )
            .unwrap();
            assert_eq!(actual.entries, vec![expected]);
            assert_eq!(
                history::latest_at(&view, tip, fixture.channel, None, Default::default())
                    .unwrap()
                    .unwrap()
                    .entry,
                expected
            );
            let result = report::replay::query(
                &view,
                view.status().revision,
                report::replay::metadata(&view, tip).unwrap(),
                fixture.channel,
                Default::default(),
                vec![],
            )
            .unwrap();
            assert_eq!(
                result.status.unwrap().latest.unwrap().transaction.hash(),
                expected.transaction
            );
            if !accepted {
                let mut index = history::index::Index::default();
                index
                    .record(fixture.channel, 2.into(), tip, &[signed.hash()])
                    .unwrap();
                assert_eq!(
                    history::latest_at(
                        &view,
                        tip,
                        fixture.channel,
                        Some(&index),
                        Default::default()
                    )
                    .unwrap()
                    .unwrap()
                    .entry,
                    expected
                );
            }
        }
        fixture.node.stop().await;
    }
}
