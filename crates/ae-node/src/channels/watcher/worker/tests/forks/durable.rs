use super::*;
use ae_chain::channel::{history, report};
use ae_tx::{PayingFor, TransactionKind, Wrapper};

fn sponsored(fixture: &Fixture, channel: [u8; 32], nonce: u64, payer_nonce: u64) -> Signed {
    let network = &fixture.node.handle.information.network;
    let inner = Transaction::new(TransactionLeaf::Channel(Box::new(
        ChannelTransaction::new(
            Operation::Deposit {
                channel,
                from: fixture.payer.public_key(),
                amount: 1.into(),
                state_hash: [nonce as u8; 32],
                round: 2.into(),
            },
            nonce.into(),
            100_000_000_000_000u64.into(),
            0.into(),
            Default::default(),
        )
        .unwrap(),
    )));
    let mut payload = network.signing_prefix(true);
    payload.extend(inner.encode());
    let tx = inner.wrap(
        Wrapper::PayingFor(PayingFor {
            payer: fixture.responder.public_key(),
            nonce: payer_nonce.into(),
            fee: 100_000_000_000_000u64.into(),
        }),
        vec![
            fixture.payer.sign(&payload),
            fixture.responder.sign(&payload),
        ],
    );
    let mut payload = network.signing_prefix(false);
    payload.extend(tx.encode());
    Arc::new(SignedTransaction::new(
        tx,
        vec![fixture.responder.sign(&payload)],
    ))
}

async fn verify(fixture: &Fixture, paid: &BTreeMap<[u8; 32], Signed>, tip: Hash256) {
    let database = fixture.database();
    let view = database.view().unwrap();
    let journal = view.channel_events(tip).unwrap().unwrap();
    assert_eq!(journal.len(), 2);
    assert!(
        journal
            .iter()
            .all(|event| event.kind == TransactionKind::PayingFor)
    );
    for (channel, tx) in paid {
        let expected = vec![
            history::Entry {
                block: fixture.created,
                transaction: fixture.channels[channel].transaction.hash(),
            },
            history::Entry {
                block: tip,
                transaction: tx.hash(),
            },
        ];
        assert_eq!(
            history::read(
                &view,
                *channel,
                history::Stop::Block(None),
                Default::default()
            )
            .unwrap()
            .entries,
            expected[..1]
        );
        let actual = fixture
            .node
            .handle
            .channel_history(
                *channel,
                history::Stop::Block(None),
                Default::default(),
                deadline(),
            )
            .await
            .unwrap();
        assert_eq!(actual.entries, expected);
        let mut cursor = fixture
            .node
            .handle
            .channel_history_cursor(
                *channel,
                history::Stop::Block(None),
                Default::default(),
                deadline(),
            )
            .await
            .unwrap();
        let mut pages = Vec::new();
        while !cursor.is_complete() {
            pages.push(
                cursor
                    .next_page(
                        history::Limits {
                            blocks: 1,
                            results: 1,
                            ..Default::default()
                        },
                        deadline(),
                    )
                    .await
                    .unwrap()
                    .entries,
            );
        }
        assert_eq!(
            pages.into_iter().rev().flatten().collect::<Vec<_>>(),
            expected
        );
        let observed = report::observation::read(
            &view,
            *channel,
            &report::Previous::Stored,
            Default::default(),
        )
        .unwrap();
        assert_eq!(
            observed
                .status
                .unwrap()
                .latest
                .unwrap()
                .transaction
                .encode(),
            tx.encode()
        );
        let resolved = report::replay::query(
            &view,
            view.status().revision,
            report::replay::metadata(&view, tip).unwrap(),
            *channel,
            Default::default(),
            vec![],
        )
        .unwrap();
        assert_eq!(
            resolved
                .status
                .unwrap()
                .latest
                .unwrap()
                .transaction
                .encode(),
            tx.encode()
        );
        assert_eq!(resolved.notifications.len(), 1);
    }
}

#[tokio::test]
async fn sponsored_channel_history_survives_database_reopens_and_rollback() {
    let fixture = Fixture::new().await;
    let mut paid = BTreeMap::new();
    for (index, channel) in fixture.channels.keys().enumerate() {
        let tx = sponsored(&fixture, *channel, index as u64 + 3, index as u64 + 1);
        admit(&fixture.node.handle, tx.clone()).await;
        paid.insert(*channel, tx);
    }
    mine_kind(
        &fixture.node.handle,
        ae_sync::chain::on_demand::control::Kind::Micro,
    )
    .await;
    let tip = fixture.database().view().unwrap().status().tip.unwrap();
    let block = fixture
        .database()
        .view()
        .unwrap()
        .require_block(tip)
        .unwrap();
    verify(&fixture, &paid, tip).await;
    let Fixture {
        node,
        payer,
        responder,
        created,
        channels,
    } = fixture;
    let path = node.preserve(()).await;
    let initial = ae_state::Trees {
        accounts: Default::default(),
        contracts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    struct Clock;
    impl ae_sync::chain::pow::generator::Clock for Clock {
        fn unix_millis(&self) -> i128 {
            3_000_000
        }
    }
    let node = Node::reopen(path, initial.clone(), Arc::new(Clock)).await;
    let fixture = Fixture {
        node,
        payer,
        responder,
        created,
        channels,
    };
    verify(&fixture, &paid, tip).await;
    {
        let database = fixture.database();
        database
            .rollback(Target::Micro(created), Default::default())
            .unwrap();
        let view = database.view().unwrap();
        assert!(view.channel_events(tip).unwrap().is_none());
        assert_eq!(view.channel_events(created).unwrap().unwrap().len(), 2);
        for (channel, tx) in &paid {
            assert!(view.location(tx.hash()).unwrap().is_none());
            let entries = history::read_committed(
                &view,
                *channel,
                history::Stop::Block(None),
                Default::default(),
            )
            .unwrap()
            .entries;
            assert_eq!(
                entries,
                vec![history::Entry {
                    block: created,
                    transaction: fixture.channels[channel].transaction.hash()
                }]
            );
        }
    }
    // Reimport uses sync origin, which suppresses live transaction publication
    // but must still persist the execution-derived journal.
    assert_eq!(fixture.accept(&block).await, tip);
    verify(&fixture, &paid, tip).await;
    fixture
        .database()
        .rollback(Target::Micro(created), Default::default())
        .unwrap();
    let Fixture { node, channels, .. } = fixture;
    let path = node.preserve(()).await;
    let node = Node::reopen(path, initial, Arc::new(Clock)).await;
    let database = node
        .handle
        .information
        .channel_watches
        .database
        .upgrade()
        .unwrap();
    let view = database.view().unwrap();
    assert!(view.channel_events(tip).unwrap().is_none());
    assert_eq!(
        view.channel_events(created).unwrap().unwrap().len(),
        channels.len()
    );
    drop(view);
    drop(database);
    node.stop().await;
}
