use super::*;
use ae_chain::channel::{history, report};
use ae_tx::{PayingFor, TransactionKind, Wrapper};

pub(super) fn closing(fixture: &Fixture, channel: [u8; 32], nonce: u64, paid: bool) -> Signed {
    let operation = Operation::CloseMutual {
        channel,
        from: ae_types::Id::new(ae_types::IdTag::Account, fixture.payer.public_key().0),
        initiator_amount: 900_000_000_000_000u64.into(),
        responder_amount: 2_000_000_000_000_000u64.into(),
    };
    if !paid {
        return signed(
            &fixture.node.handle,
            &fixture.payer,
            &fixture.responder,
            nonce,
            operation,
        );
    }
    let inner = Transaction::new(TransactionLeaf::Channel(Box::new(
        ChannelTransaction::new(
            operation,
            nonce.into(),
            100_000_000_000_000u64.into(),
            0.into(),
            Default::default(),
        )
        .unwrap(),
    )));
    let network = &fixture.node.handle.information.network;
    let mut payload = network.signing_prefix(true);
    payload.extend(inner.encode());
    let tx = inner.wrap(
        Wrapper::PayingFor(PayingFor {
            payer: fixture.responder.public_key(),
            nonce: 1.into(),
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

fn matches_closed(closed: &report::Closed<()>, signed: &Signed, block: Hash256) {
    assert_eq!(
        closed.fields.transaction_type,
        TransactionKind::ChannelCloseMutual
    );
    assert_eq!(closed.fields.transaction_hash, signed.hash());
    assert_eq!(closed.fields.block, block);
    assert_eq!(closed.fields.height, 1.into());
    assert_eq!(closed.transaction.encode(), signed.encode());
}

async fn audit(
    fixture: &Fixture,
    transactions: &BTreeMap<[u8; 32], Signed>,
    blocks: &BTreeMap<[u8; 32], Hash256>,
) {
    let database = fixture.database();
    let view = database.view().unwrap();
    let top = view.status().tip.unwrap();
    for (channel, signed) in transactions {
        let block = blocks[channel];
        assert_ne!(top, block);
        let observed = fixture
            .node
            .handle
            .channel_change_observation(
                *channel,
                report::Previous::Unknown,
                Default::default(),
                deadline(),
            )
            .await
            .unwrap();
        assert_eq!(observed.tip, top);
        assert!(observed.status.is_none());
        matches_closed(&observed.closed.unwrap(), signed, block);
        let resolved = report::replay::query(
            &view,
            view.status().revision,
            report::replay::metadata(&view, top).unwrap(),
            *channel,
            Default::default(),
            vec![],
        )
        .unwrap();
        assert!(resolved.status.is_none());
        assert_eq!(resolved.notifications.len(), 1);
        let Notification::Closed {
            channel: actual,
            report,
        } = &resolved.notifications[0].0
        else {
            panic!("closed report")
        };
        assert_eq!(actual, channel);
        matches_closed(report, signed, block);
        assert!(matches!(
            report::observation::read(
                &view,
                *channel,
                &report::Previous::Unknown,
                report::observation::Limits {
                    blocks: 1,
                    ..Default::default()
                },
            ),
            Err(report::observation::Error::ResourceLimit)
        ));
    }
    let unknown = fixture
        .node
        .handle
        .channel_change_observation(
            [99; 32],
            report::Previous::Unknown,
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
    assert!(unknown.status.is_none() && unknown.closed.is_none());
}

#[tokio::test]
async fn close_status_and_watch_share_a_pass_without_losing_closure_reports() {
    for paid in [false, true] {
        let fixture = Fixture::new().await;
        let channel = *fixture.channels.keys().next().unwrap();
        let parent = &fixture.node.handle;
        let mut client = parent.watch_channels(deadline()).await.unwrap();
        let checkpoint = client
            .register_checkpoint(
                channel,
                vec![
                    Request::Watch,
                    Request::Close {
                        minimum_depth: 1.into(),
                    },
                ],
                deadline(),
            )
            .await
            .unwrap();
        let signed = closing(&fixture, channel, 3, paid);
        admit(parent, signed.clone()).await;
        mine_kind(parent, ae_sync::chain::on_demand::control::Kind::Micro).await;
        let closed_at = fixture.database().view().unwrap().status().tip.unwrap();
        // Close sorts before Watch. Its absent status must not become a
        // cached empty report that suppresses the later watch notification.
        let Notification::Closed {
            channel: actual,
            report,
        } = client.recv(deadline()).await.unwrap()
        else {
            panic!("closed report");
        };
        assert_eq!(actual, channel);
        matches_closed(&report, &signed, closed_at);
        client.barrier(deadline()).await.unwrap();
        quiet(&mut client).await;
        mine(parent).await;
        let Notification::MinimumDepth {
            channel: actual,
            transaction,
            tag,
        } = client.recv(deadline()).await.unwrap()
        else {
            panic!("close minimum depth");
        };
        assert_eq!(actual, channel);
        assert!(transaction.is_none());
        assert_eq!(tag, "close");
        client.barrier(deadline()).await.unwrap();
        quiet(&mut client).await;
        drop((client, checkpoint));
        fixture.node.stop().await;
    }
}

#[tokio::test]
async fn ordinary_and_sponsored_closures_survive_later_blocks_reopen_and_rollback() {
    let fixture = Fixture::new().await;
    let (mut client, checkpoints) = fixture.client().await;
    let mut transactions = BTreeMap::new();
    for (index, channel) in fixture.channels.keys().enumerate() {
        let signed = closing(&fixture, *channel, index as u64 + 3, index == 1);
        admit(&fixture.node.handle, signed.clone()).await;
        transactions.insert(*channel, signed);
    }
    {
        let database = fixture.database();
        let view = database.view().unwrap();
        let tip = view.status().tip.unwrap();
        let height = view.require_header(tip).unwrap().common().height;
        let mut trees = view.trees(tip, Default::default()).unwrap();
        fixture
            .node
            .key_preparation
            .execution
            .with_config(|config| {
                for (channel, signed) in &transactions {
                    let result = ae_execution::transactions::execute_signed(
                        signed,
                        &mut trees,
                        &ae_execution::Context::transaction(height, ae_protocol::Protocol::Ceres),
                        config,
                    );
                    assert!(result.is_ok(), "channel {channel:?}: {result:?}");
                }
            });
    }
    // The sponsor and ordinary sender have different pool origins. Candidate
    // order need not satisfy the sponsored inner nonce in the first block.
    let mut blocks = BTreeMap::new();
    for _ in 0..4 {
        mine_kind(
            &fixture.node.handle,
            ae_sync::chain::on_demand::control::Kind::Micro,
        )
        .await;
        let database = fixture.database();
        let view = database.view().unwrap();
        for (channel, signed) in &transactions {
            if let Some(block) = view.location(signed.hash()).unwrap() {
                blocks.insert(*channel, block);
            }
        }
        if blocks.len() == transactions.len() {
            break;
        }
    }
    assert_eq!(blocks.len(), transactions.len());
    {
        let database = fixture.database();
        let view = database.view().unwrap();
        for (channel, signed) in &transactions {
            let block = blocks[channel];
            assert_eq!(
                view.location(signed.hash()).unwrap(),
                Some(block),
                "channel {channel:?}"
            );
            assert!(
                view.trees(block, Default::default())
                    .unwrap()
                    .channels
                    .lookup(*channel)
                    .unwrap()
                    .is_none()
            );
            assert!(
                view.channel_events(block)
                    .unwrap()
                    .unwrap()
                    .iter()
                    .any(|event| event.channel == *channel && event.transaction == signed.hash())
            );
        }
    }
    for (channel, signed) in &transactions {
        let Notification::Closed {
            channel: actual,
            report,
        } = client.recv(deadline()).await.unwrap()
        else {
            panic!("closed notification")
        };
        assert_eq!(actual, *channel);
        matches_closed(&report, signed, blocks[channel]);
    }
    client.barrier(deadline()).await.unwrap();
    mine(&fixture.node.handle).await;
    audit(&fixture, &transactions, &blocks).await;
    quiet(&mut client).await;
    drop((client, checkpoints));
    let Fixture {
        node,
        payer,
        responder,
        created,
        channels,
    } = fixture;
    let path = node.preserve(()).await;
    struct Clock;
    impl ae_sync::chain::pow::generator::Clock for Clock {
        fn unix_millis(&self) -> i128 {
            3_000_000
        }
    }
    let initial = ae_state::Trees {
        accounts: Default::default(),
        contracts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    let node = Node::reopen(path, initial, Arc::new(Clock)).await;
    let fixture = Fixture {
        node,
        payer,
        responder,
        created,
        channels,
    };
    audit(&fixture, &transactions, &blocks).await;
    // Registration retains its native no-initial-audit contract. A restarted
    // client can explicitly obtain the closure through the runtime audit.
    let (mut fresh, checkpoints) = fixture.client().await;
    quiet(&mut fresh).await;
    fixture
        .database()
        .rollback(Target::Micro(created), Default::default())
        .unwrap();
    for channel in transactions.keys() {
        let observation = fixture
            .node
            .handle
            .channel_change_observation(
                *channel,
                report::Previous::Unknown,
                Default::default(),
                deadline(),
            )
            .await
            .unwrap();
        assert!(observation.closed.is_none());
        assert_eq!(observation.status.unwrap().latest.unwrap().block, created);
        let history = fixture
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
        assert_eq!(history.entries.len(), 1);
    }
    for block in blocks.values() {
        assert!(
            fixture
                .database()
                .view()
                .unwrap()
                .channel_events(*block)
                .unwrap()
                .is_none()
        );
    }
    drop((fresh, checkpoints));
    fixture.node.stop().await;
}
