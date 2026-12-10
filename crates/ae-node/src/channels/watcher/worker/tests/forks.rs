use super::*;
use ae_chain::repository::rollback::Target;
use ae_codec::api::{self, ApiType};
use ae_crypto::Ed25519SecretKey;
use ae_state::channels::{Nonce, channel_id};
use ae_tx::{
    CanonicalTransaction, ChannelTransaction, SignedTransaction, Transaction, TransactionLeaf,
    channels::{CreateDelegates, Operation},
};
mod closed;
mod durable;
mod long;

type Signed = Arc<SignedTransaction<Transaction>>;
struct Expected {
    transaction: Signed,
    state_hash: [u8; 32],
}
struct Fixture {
    node: Node,
    payer: Ed25519SecretKey,
    responder: Ed25519SecretKey,
    created: Hash256,
    channels: BTreeMap<[u8; 32], Expected>,
}
fn signed(
    parent: &runtime::Handle,
    payer: &Ed25519SecretKey,
    responder: &Ed25519SecretKey,
    nonce: u64,
    operation: Operation,
) -> Signed {
    let tx = ChannelTransaction::new(
        operation,
        nonce.into(),
        100_000_000_000_000u64.into(),
        0.into(),
        Default::default(),
    )
    .unwrap();
    let mut bytes = parent.information.network.signing_prefix(false);
    bytes.extend(tx.encode());
    Arc::new(SignedTransaction::new(
        Transaction::new(TransactionLeaf::Channel(Box::new(tx))),
        vec![payer.sign(&bytes), responder.sign(&bytes)],
    ))
}
async fn admit(parent: &runtime::Handle, tx: Signed) {
    parent
        .worker_bindings()
        .unwrap()
        .admission
        .current()
        .unwrap()
        .client
        .push(tx, ae_mempool::pool::Event::Created, false)
        .unwrap()
        .await
        .unwrap();
}
impl Fixture {
    fn key(&self, parent: Hash256, time: i128) -> ae_chain::block::Block {
        use ae_sync::chain::pow::{
            generator::Clock,
            preparation::{Builder, Request},
        };
        struct Fixed(i128);
        impl Clock for Fixed {
            fn unix_millis(&self) -> i128 {
                self.0
            }
        }
        let snapshots = ae_storage::snapshots::Owner::current(&self.database()).unwrap();
        let builder = Builder::new(snapshots, self.node.key_preparation.clone()).unwrap();
        let prepared = builder
            .start(
                Request {
                    parent,
                    miner: self.payer.public_key(),
                    beneficiary: self.payer.public_key(),
                    release_info: 0,
                },
                Arc::new(Fixed(time)),
            )
            .unwrap()
            .wait()
            .unwrap()
            .result
            .unwrap();
        ae_chain::block::Block::Key(prepared.header)
    }
    async fn accept(&self, block: &ae_chain::block::Block) -> Hash256 {
        self.node
            .handle
            .importer()
            .unwrap()
            .import_block(block.encode().unwrap(), 3_000_000)
            .unwrap()
            .wait()
            .await
            .unwrap();
        block.hash().unwrap()
    }
    async fn new() -> Self {
        let payer = Ed25519SecretKey::from_seed(&[81; 32]);
        let responder = Ed25519SecretKey::from_seed(&[82; 32]);
        let node = Node::with_allocations(serde_json::json!({
            api::encode(ApiType::AccountPubkey,payer.public_key().as_ref()):1_000_000_000_000_000_000u64,
            api::encode(ApiType::AccountPubkey,responder.public_key().as_ref()):1_000_000_000_000_000_000u64,
        })).await;
        let parent = &node.handle;
        mine(parent).await;
        let mut channels = BTreeMap::new();
        for nonce in [1u64, 2] {
            let channel = channel_id(
                payer.public_key(),
                Nonce::Number(&nonce.into()),
                responder.public_key(),
            )
            .0;
            let state_hash = [nonce as u8; 32];
            let transaction = signed(
                parent,
                &payer,
                &responder,
                nonce,
                Operation::Create {
                    initiator: payer.public_key(),
                    responder: responder.public_key(),
                    initiator_amount: 1_000_000_000_000_000u64.into(),
                    responder_amount: 2_000_000_000_000_000u64.into(),
                    reserve: 10.into(),
                    lock_period: 2.into(),
                    delegates: CreateDelegates::Separate {
                        initiator: vec![],
                        responder: vec![],
                    },
                    state_hash,
                },
            );
            admit(parent, transaction.clone()).await;
            channels.insert(
                channel,
                Expected {
                    transaction,
                    state_hash,
                },
            );
        }
        mine_kind(parent, ae_sync::chain::on_demand::control::Kind::Micro).await;
        let created = parent
            .information
            .channel_watches
            .database
            .upgrade()
            .unwrap()
            .view()
            .unwrap()
            .status()
            .tip
            .unwrap();
        Self {
            node,
            payer,
            responder,
            created,
            channels,
        }
    }
    fn database(&self) -> Arc<ae_storage::Database> {
        self.node
            .handle
            .information
            .channel_watches
            .database
            .upgrade()
            .unwrap()
    }
    async fn client(&self) -> (Client, Vec<Checkpoint>) {
        let mut client = self.node.handle.watch_channels(deadline()).await.unwrap();
        let mut checkpoints = vec![];
        for channel in self.channels.keys() {
            checkpoints.push(
                client
                    .register_checkpoint(*channel, vec![Request::Watch], deadline())
                    .await
                    .unwrap(),
            );
        }
        (client, checkpoints)
    }
    async fn deposit(&self) -> BTreeMap<[u8; 32], Expected> {
        let parent = &self.node.handle;
        mine(parent).await;
        self.deposit_round(2, 3).await
    }
    async fn deposit_round(&self, round: u64, first_nonce: u64) -> BTreeMap<[u8; 32], Expected> {
        let parent = &self.node.handle;
        let mut transactions = BTreeMap::new();
        for (offset, channel) in self.channels.keys().enumerate() {
            let nonce = offset as u64 + first_nonce;
            let state_hash = [nonce as u8; 32];
            let transaction = signed(
                parent,
                &self.payer,
                &self.responder,
                nonce,
                Operation::Deposit {
                    channel: *channel,
                    from: self.payer.public_key(),
                    amount: 1.into(),
                    state_hash,
                    round: round.into(),
                },
            );
            admit(parent, transaction.clone()).await;
            transactions.insert(
                *channel,
                Expected {
                    transaction,
                    state_hash,
                },
            );
        }
        mine_kind(parent, ae_sync::chain::on_demand::control::Kind::Micro).await;
        transactions
    }
}
async fn change(
    client: &mut Client,
    channel: [u8; 32],
    expected: &Expected,
    round: u64,
    block: Hash256,
) {
    let Notification::Change(change) = client.recv(deadline()).await.unwrap() else {
        panic!("channel change")
    };
    assert_eq!(change.channel_id, channel);
    assert_eq!(change.transaction_hash(), expected.transaction.hash());
    assert_eq!(
        change.latest.transaction.encode(),
        expected.transaction.encode()
    );
    assert_eq!(change.latest.block, block);
    assert_eq!(change.channel.round, round.into());
    assert_eq!(change.channel.state_hash, expected.state_hash);
}
async fn pending(client: &Client) {
    assert!(matches!(
        client
            .barrier(Instant::now() + Duration::from_millis(10))
            .await,
        Err(Error::Timeout)
    ));
}
async fn quiet(client: &mut Client) {
    assert!(matches!(
        client
            .recv(Instant::now() + Duration::from_millis(10))
            .await,
        Err(Error::Timeout)
    ));
}

#[tokio::test]
async fn same_height_rollback_reports_restored_transactions_and_accepts_fresh_registration() {
    let fixture = Fixture::new().await;
    let db = fixture.database();
    let parent = &fixture.node.handle;
    let (mut client, checkpoints) = fixture.client().await;
    let first = fixture.deposit().await;
    let first_block = db.view().unwrap().status().tip.unwrap();
    for (channel, expected) in &first {
        change(&mut client, *channel, expected, 2, first_block).await;
    }
    client.barrier(deadline()).await.unwrap();
    let second = fixture.deposit_round(3, 5).await;
    let second_block = db.view().unwrap().status().tip.unwrap();
    let view = db.view().unwrap();
    assert_ne!(first_block, second_block);
    assert_eq!(
        view.require_header(first_block).unwrap().common().height,
        view.require_header(second_block).unwrap().common().height
    );
    for (channel, expected) in &second {
        change(&mut client, *channel, expected, 3, second_block).await;
    }
    client.barrier(deadline()).await.unwrap();
    db.rollback(Target::Micro(first_block), Default::default())
        .unwrap();
    for (channel, expected) in &first {
        change(&mut client, *channel, expected, 2, first_block).await;
    }
    let status = db.view().unwrap().status();
    assert_eq!(status.tip, Some(first_block));
    assert_eq!(client.progress(deadline()).await.unwrap().observed, status);
    for checkpoint in &checkpoints {
        checkpoint.check().unwrap();
    }
    let channels: Vec<_> = first.keys().copied().collect();
    inspect(parent, move |worker| {
        for channel in channels {
            let height = 2.into();
            assert!(
                worker
                    .index
                    .at_block(channel, &height, first_block)
                    .unwrap()
                    .is_some()
            );
            assert!(
                worker
                    .index
                    .at_block(channel, &height, second_block)
                    .unwrap()
                    .is_some()
            );
        }
    })
    .await;
    let mut fresh = parent.watch_channels(deadline()).await.unwrap();
    for (channel, expected) in &first {
        fresh.register(*channel, deadline()).await.unwrap();
        let audit = parent
            .channel_change_observation(
                *channel,
                ae_chain::channel::report::Previous::Unknown,
                Default::default(),
                deadline(),
            )
            .await
            .unwrap()
            .status
            .unwrap()
            .latest
            .unwrap();
        assert_eq!(audit.block, first_block);
        assert_eq!(audit.transaction.as_ref(), expected.transaction.as_ref());
    }
    // A normal later deposit reaches both existing and freshly registered
    // watchers after the detached equal-height cache entries were retained.
    mine(parent).await;
    let third = fixture.deposit_round(3, 5).await;
    let third_block = db.view().unwrap().status().tip.unwrap();
    for (channel, expected) in &third {
        change(&mut client, *channel, expected, 3, third_block).await;
        change(&mut fresh, *channel, expected, 3, third_block).await;
    }
    silence(&mut client).await;
    silence(&mut fresh).await;
    drop((client, fresh));
    fixture.node.stop().await;
}

#[tokio::test]
async fn rollback_and_competing_fork_faults_resume_the_original_audit_and_deliver_each_restored_channel_once()
 {
    for (competing, point, delivered) in [false, true].into_iter().flat_map(|competing| {
        [
            (Point::AfterBegin, 0),
            (Point::AfterDelivery, 1),
            (Point::BeforeCommit, 2),
        ]
        .into_iter()
        .map(move |(point, delivered)| (competing, point, delivered))
    }) {
        let fixture = Fixture::new().await;
        let parent = &fixture.node.handle;
        let db = fixture.database();
        let (mut client, checkpoints) = fixture.client().await;
        let transactions = fixture.deposit().await;
        let tip = db.view().unwrap().status().tip.unwrap();
        for (channel, expected) in &transactions {
            change(&mut client, *channel, expected, 2, tip).await;
        }
        let alternative = if competing {
            let equal = fixture.key(fixture.created, 2_000_000);
            let side = fixture.accept(&equal).await;
            assert_eq!(db.view().unwrap().status().tip, Some(tip));
            Some(fixture.key(side, 2_001_000))
        } else {
            None
        };
        let before = client.barrier(deadline()).await.unwrap();
        let capacity = parent.importer().unwrap().available();
        let (entered, release) = parent.information.channel_watches.hub.probes.arm(point);
        if let Some(block) = alternative {
            let selected = fixture.accept(&block).await;
            assert_eq!(db.view().unwrap().status().tip, Some(selected));
        } else {
            db.rollback(Target::Micro(fixture.created), Default::default())
                .unwrap();
        }
        let expected = db.view().unwrap().status();
        if competing {
            let change = db
                .view()
                .unwrap()
                .event(expected.revision)
                .unwrap()
                .unwrap();
            assert_eq!(change.ancestor, Some(fixture.created));
            assert!(change.detached.contains(&tip));
            let batch = db
                .events()
                .after(&db.events().at_revision(before).unwrap(), 1)
                .unwrap();
            assert!(
                batch.records[0]
                    .effects()
                    .any(|effect| matches!(effect, Effect::TopChanged(_)))
            );
            assert!(
                !batch.records[0]
                    .effects()
                    .any(|effect| matches!(effect, Effect::Reverted(_)))
            );
        }
        let paused = tokio::time::timeout_at(deadline(), entered)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(paused.revision, before);
        let entries: Vec<_> = fixture.channels.iter().collect();
        for (channel, expected) in &entries[..delivered] {
            change(&mut client, **channel, expected, 1, fixture.created).await;
        }
        quiet(&mut client).await;
        pending(&client).await;
        // Recovery must complete this exact historical audit before advertising
        // its source revision, including a panic after all reports were sent.
        let (committing, finish) = parent
            .information
            .channel_watches
            .hub
            .probes
            .gate(Point::BeforeCommit, false);
        release.send(()).unwrap();
        let paused = tokio::time::timeout_at(deadline(), committing)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(paused.revision, before);
        for (channel, expected) in &entries[delivered..] {
            change(&mut client, **channel, expected, 1, fixture.created).await;
        }
        quiet(&mut client).await;
        pending(&client).await;
        finish.send(()).unwrap();
        let progress = client.progress(deadline()).await.unwrap();
        assert_eq!(progress.observed, expected);
        assert!(progress.interruption.is_none());
        for checkpoint in &checkpoints {
            checkpoint.check().unwrap();
        }
        let created = fixture.created;
        inspect(parent, move |worker| {
            assert_eq!(worker.requests.len(), 2);
            assert_eq!(worker.heights.len(), 2);
            assert_eq!(worker.index.len(), 2);
            for channel in worker.heights.keys() {
                let latest = worker.index.latest(*channel).unwrap().unwrap();
                assert_eq!(latest.height, 1.into());
                assert_eq!(latest.entry.block, created);
            }
        })
        .await;
        silence(&mut client).await;
        assert_eq!(parent.importer().unwrap().available(), capacity);
        assert!(parent.status().ready);
        drop(client);
        fixture.node.stop().await;
    }
}

#[tokio::test]
async fn blocking_read_panics_resume_the_pending_request_and_exhaust_the_shared_restart_budget() {
    for failures in [1, 5, 6] {
        let mut fixture = Fixture::new().await;
        let parent = fixture.node.handle.clone();
        let db = fixture.database();
        let (mut client, checkpoints) = fixture.client().await;
        let before = client.barrier(deadline()).await.unwrap();
        let importer = parent.importer().unwrap();
        let capacity = importer.available();
        let (entered, release) = parent
            .information
            .channel_watches
            .hub
            .probes
            .gate(Point::AfterDelivery, false);
        let transactions = fixture.deposit().await;
        let status = db.view().unwrap().status();
        let tip = status.tip.unwrap();
        let paused = tokio::time::timeout_at(deadline(), entered)
            .await
            .unwrap()
            .unwrap();
        assert!(paused.revision > before);
        let entries: Vec<_> = transactions.iter().collect();
        change(&mut client, *entries[0].0, entries[0].1, 2, tip).await;
        quiet(&mut client).await;
        pending(&client).await;
        parent
            .information
            .channel_watches
            .hub
            .probes
            .panic_reads(failures);
        release.send(()).unwrap();
        if failures < 6 {
            change(&mut client, *entries[1].0, entries[1].1, 2, tip).await;
            let progress = client.progress(deadline()).await.unwrap();
            assert_eq!(progress.observed, status);
            assert!(progress.interruption.is_none());
            for checkpoint in &checkpoints {
                checkpoint.check().unwrap();
            }
            silence(&mut client).await;
            assert!(parent.status().ready);
            let mut fresh = parent.watch_channels(deadline()).await.unwrap();
            fresh.register([255; 32], deadline()).await.unwrap();
            assert_eq!(parent.channel_watch_count(), 3);
            drop(fresh);
            tokio::time::timeout_at(deadline(), async {
                while importer.available() != capacity {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            drop(client);
            fixture.node.stop().await;
        } else {
            let exit =
                tokio::time::timeout_at(deadline(), fixture.node.running.take().unwrap().wait())
                    .await
                    .unwrap()
                    .unwrap();
            assert!(exit.status().joined);
            assert!(matches!(
                exit.status().failure,
                Some(runtime::Error::Channels(
                    crate::channels::application::Error::RestartIntensity
                ))
            ));
            assert!(client.recv(deadline()).await.is_err());
            assert!(client.progress(deadline()).await.is_err());
            for checkpoint in &checkpoints {
                assert!(checkpoint.check().is_err());
            }
            assert!(parent.watch_channels(deadline()).await.is_err());
            assert_eq!(parent.channel_watch_count(), 0);
        }
    }
}

#[tokio::test]
async fn missing_historical_data_after_a_report_is_terminal_instead_of_retrying_at_a_new_tip() {
    let fixture = Fixture::new().await;
    let parent = &fixture.node.handle;
    let db = fixture.database();
    let (mut client, checkpoints) = fixture.client().await;
    let capacity = parent.importer().unwrap().available();
    let (entered, release) = parent
        .information
        .channel_watches
        .hub
        .probes
        .gate(Point::AfterDelivery, false);
    let transactions = fixture.deposit().await;
    let tip = db.view().unwrap().status().tip.unwrap();
    tokio::time::timeout_at(deadline(), entered)
        .await
        .unwrap()
        .unwrap();
    let (channel, expected) = transactions.first_key_value().unwrap();
    change(&mut client, *channel, expected, 2, tip).await;
    // Administrative rollback really removes this admitted microblock while
    // the first report has already reached its client. No fake error is used.
    db.rollback(Target::Micro(fixture.created), Default::default())
        .unwrap();
    assert!(db.view().unwrap().header(tip).unwrap().is_none());
    pending(&client).await;
    release.send(()).unwrap();
    let failed = |error: &Error| matches!(error, Error::Data(error) if matches!(error.as_ref(), read::Error::Repository(ae_chain::repository::Error::Missing(hash)) if *hash == tip));
    assert!(failed(&client.recv(deadline()).await.unwrap_err()));
    assert!(failed(&client.progress(deadline()).await.unwrap_err()));
    for checkpoint in &checkpoints {
        assert!(failed(&checkpoint.check().unwrap_err()));
    }
    assert!(parent.watch_channels(deadline()).await.is_err());
    tokio::time::timeout_at(deadline(), async {
        while parent.importer().unwrap().available() != capacity {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(parent.channel_watch_count(), 0);
    assert!(parent.status().ready);
    drop(client);
    fixture.node.stop().await;
}

#[tokio::test]
async fn evicted_source_history_after_partial_delivery_stays_explicit_after_panic_recovery() {
    let fixture = Fixture::new().await;
    let parent = &fixture.node.handle;
    let db = fixture.database();
    let source = db.events();
    let (mut client, checkpoints) = fixture.client().await;
    let (entered, release) = parent
        .information
        .channel_watches
        .hub
        .probes
        .arm(Point::AfterDelivery);
    let transactions = fixture.deposit().await;
    let tip = db.view().unwrap().status().tip.unwrap();
    let admitted = source.cursor();
    let paused = tokio::time::timeout_at(deadline(), entered)
        .await
        .unwrap()
        .unwrap();
    assert!(paused.revision < admitted.revision());
    let entries: Vec<_> = transactions.iter().collect();
    change(&mut client, *entries[0].0, entries[0].1, 2, tip).await;
    // Produce real committed revisions on the same tiny, retained chain while
    // this client is paused. No fabricated cursor or source swap causes the gap.
    tokio::time::timeout_at(deadline(), async {
        for n in 0..source.info().limits.records + 2 {
            db.rollback(Target::Micro(tip), Default::default()).unwrap();
            if n % 16 == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    })
    .await
    .unwrap();
    let gap = source.after(&admitted, 1).unwrap_err();
    assert!(matches!(gap, events::Error::Gap { missed, .. } if missed > 0));
    let (committing, finish) = parent
        .information
        .channel_watches
        .hub
        .probes
        .gate(Point::BeforeCommit, false);
    release.send(()).unwrap();
    let paused = tokio::time::timeout_at(deadline(), committing)
        .await
        .unwrap()
        .unwrap();
    assert!(paused.revision < admitted.revision());
    change(&mut client, *entries[1].0, entries[1].1, 2, tip).await;
    quiet(&mut client).await;
    pending(&client).await;
    finish.send(()).unwrap();
    assert!(matches!(client.recv(deadline()).await, Err(Error::Source(error)) if error == gap));
    assert!(matches!(client.barrier(deadline()).await, Err(Error::Source(error)) if error == gap));
    for checkpoint in &checkpoints {
        assert!(matches!(checkpoint.check(), Err(Error::Source(error)) if error == gap));
    }
    assert!(parent.watch_channels(deadline()).await.is_err());
    assert_eq!(parent.channel_watch_count(), 0);
    assert!(parent.status().ready);
    drop(client);
    fixture.node.stop().await;
}
