use super::*;
use ae_storage::pool::worker;
use ae_sync::chain::hyperchain::scoped;
use ae_vm_fate::maps::order::Otp26;

type Parents = delivery::Delivery<Otp26, live::StateReader, live::StateReader>;
struct Clock {
    wall: u64,
    tick: Instant,
}
impl Clock {
    fn new(wall: u64) -> Self {
        Self {
            wall,
            tick: Instant::now(),
        }
    }
}
struct Rig {
    importer: Importer,
    producer: scoped::Producer<Otp26>,
    owner: managed::Owner,
    parents: Parents,
    pool: worker::Worker,
    pair: Pair,
}
impl Rig {
    fn new(node: &Node, eoe: bool) -> Self {
        let source = source(node);
        let pair = Pair::new(false);
        let (importer, accepted) = Importer::new_hyperchain_scoped(
            node.db.clone(),
            node.config.clone(),
            pair.inputs(),
            Default::default(),
        )
        .unwrap();
        let producer = accepted.producer();
        let mut settings = cfg(node);
        if eoe {
            settings.eoe.block_time = 1000.into();
        }
        let mut owner = if eoe {
            candidate::configured_owner(node, &source, &pair, settings)
        } else {
            candidate::owner(node, &source, &pair, settings)
        };
        let parents = owner.parent_delivery(accepted).unwrap();
        let pool = candidate::pool(node);
        Self {
            importer,
            producer,
            owner,
            parents,
            pool,
            pair,
        }
    }
    fn begin(&mut self, strict: bool) -> Attempt<Otp26> {
        let mut settings = config();
        settings.strictly_follow_top = strict;
        self.owner
            .begin_production(self.producer.clone(), self.pool.client(), settings)
            .unwrap()
    }
    fn tick(
        &mut self,
        attempt: &mut Attempt<Otp26>,
        clock: &mut Clock,
    ) -> Result<Progress, production::Error> {
        step(&mut self.owner);
        self.parents.step().unwrap();
        let progress = attempt.step(&mut self.owner, &self.importer, clock.wall, clock.tick)?;
        if progress == Progress::Waiting
            && let Some(next) = attempt.deadline()
        {
            clock.wall += next.saturating_duration_since(clock.tick).as_millis() as u64;
            clock.tick = next;
        }
        std::thread::sleep(Duration::from_millis(1));
        Ok(progress)
    }
    fn signed(&mut self, attempt: &mut Attempt<Otp26>, kind: Kind, clock: &mut Clock) {
        let end = Instant::now() + Duration::from_secs(15);
        loop {
            assert!(Instant::now() < end, "waiting for {kind:?}: {attempt:?}");
            if self.tick(attempt, clock).unwrap() == Progress::Signed(kind) {
                return;
            }
        }
    }
    fn finish(&mut self, attempt: &mut Attempt<Otp26>, clock: &mut Clock) -> Vec<Progress> {
        let end = Instant::now() + Duration::from_secs(15);
        let mut progress = vec![];
        while !attempt.ready() {
            assert!(Instant::now() < end, "{attempt:?}");
            progress.push(self.tick(attempt, clock).unwrap());
        }
        progress
    }
    fn rejected(&mut self, attempt: &mut Attempt<Otp26>, clock: &mut Clock) -> production::Error {
        let end = Instant::now() + Duration::from_secs(15);
        loop {
            assert!(Instant::now() < end && !attempt.ready(), "{attempt:?}");
            if let Err(error) = self.tick(attempt, clock) {
                return error;
            }
        }
    }
    async fn close(self) {
        let Self {
            importer,
            producer,
            owner,
            parents,
            pool,
            pair,
        } = self;
        drop(producer);
        drop(parents);
        assert!(owner.shutdown().errors.is_empty());
        pool.shutdown().unwrap();
        importer.stop();
        importer.join().await;
        drop(pair);
    }
}
fn eoe_node() -> Node {
    let mut node = Node::new(1);
    Arc::make_mut(&mut node.config.profile).order =
        common::hyperchain::order(&candidate::DATA["profile"]);
    let storage = inserted(&node);
    for block in node.blocks().iter().take(4) {
        storage.insert(block, 1_000_000, Origin::Gossip).unwrap();
    }
    drop(storage);
    node.config.rules.consensus.child_block_time = 1000.into();
    node
}
#[derive(Debug, PartialEq, Eq)]
struct Durable {
    status: repo::Status,
    record: repo::Record,
    checkpoint: repo::hyperchain::journal::Checkpoint,
    event: Option<repo::hyperchain::journal::Record>,
}
fn durable(node: &Node) -> Durable {
    let view = node.db.view().unwrap();
    let status = view.status();
    Durable {
        status,
        record: view.require_record(status.tip.unwrap()).unwrap(),
        checkpoint: view.hyperchain_checkpoint().unwrap(),
        event: view.hyperchain_event(status.revision).unwrap(),
    }
}
fn obsolete(error: &production::Error) {
    let production::Error::Admission(failure) = error else {
        panic!("{error:?}")
    };
    assert_eq!(failure.error, ae_sync::chain::Error::Stale);
    assert!(failure.progress.as_ref().unwrap().accepted.is_empty());
}

#[tokio::test]
async fn strict_eoe_production_submits_micro_then_key_with_each_actual_signed_parent() {
    assert!(!Config::default().strictly_follow_top);
    let node = eoe_node();
    let before = durable(&node);
    let mut rig = Rig::new(&node, true);
    let mut attempt = rig.begin(true);
    let progress = rig.finish(&mut attempt, &mut Clock::new(25003));
    assert!(progress.contains(&Progress::Submitted(Kind::Micro)));
    assert!(progress.contains(&Progress::Submitted(Kind::Key)));
    let done = attempt.finish().unwrap();
    let Outcome::Produced {
        micro: Some(micro),
        key,
        is_eoe,
        hole,
    } = done.outcome
    else {
        panic!()
    };
    assert!(is_eoe && !hole);
    let view = node.db.view().unwrap();
    let micro_block = view.require_block(micro.hash).unwrap();
    let key_block = view.require_block(key.hash).unwrap();
    assert_eq!(
        micro_block.header().common().previous_hash,
        before.status.tip.unwrap().0
    );
    assert_eq!(key_block.header().common().previous_hash, micro.hash.0);
    assert_eq!(done.parent, micro.hash);
    assert_ne!(done.parent, done.original_parent);
    assert_eq!(view.status().tip, Some(key.hash));
    assert_eq!(view.status().revision, before.status.revision + 2);
    for revision in before.status.revision + 1..=before.status.revision + 2 {
        assert_eq!(
            view.hyperchain_event(revision)
                .unwrap()
                .unwrap()
                .context
                .origin,
            publication::Origin::Created
        );
    }
    drop(view);
    rig.close().await;
}

#[tokio::test]
async fn signed_key_strict_parent_rejects_received_top_change_while_unrestricted_remains_valid() {
    for strict in [false, true] {
        let node = Node::new(1);
        let original = node.db.view().unwrap().status().tip.unwrap();
        let mut rig = Rig::new(&node, false);
        let mut attempt = rig.begin(strict);
        let mut clock = Clock::new(1000);
        rig.signed(&mut attempt, Kind::Key, &mut clock);
        let signed = attempt.pending_block().unwrap().clone();
        let hash = signed.hash().unwrap();
        assert_eq!(signed.header().common().previous_hash, original.0);
        for block in node.blocks().iter().take(2) {
            rig.importer
                .import_block(block.encode().unwrap(), 1_000_000)
                .unwrap()
                .wait()
                .await
                .unwrap();
        }
        let received = durable(&node);
        assert_ne!(received.status.tip, Some(original));
        assert!(node.db.view().unwrap().block(hash).unwrap().is_none());
        if strict {
            let error = rig.rejected(&mut attempt, &mut clock);
            obsolete(&error);
            assert_eq!(attempt.retry(), Err(error));
            assert!(attempt.accepted_micro().is_none());
            assert_eq!(durable(&node), received);
            assert!(node.db.view().unwrap().block(hash).unwrap().is_none());
            assert!(!rig.importer.recovery_required());
            drop(attempt);
        } else {
            rig.finish(&mut attempt, &mut clock);
            let Outcome::Produced {
                micro: None, key, ..
            } = attempt.finish().unwrap().outcome
            else {
                panic!()
            };
            assert_eq!(key.hash, hash);
            assert_eq!(
                node.db.view().unwrap().status().revision,
                received.status.revision + 1
            );
            assert_eq!(node.db.view().unwrap().require_block(hash).unwrap(), signed);
        }
        rig.close().await;
    }
}

#[tokio::test]
async fn signed_micro_strict_parent_rejects_received_duplicate_without_second_publication() {
    let node = eoe_node();
    let original = node.db.view().unwrap().status().tip.unwrap();
    let mut rig = Rig::new(&node, true);
    let mut attempt = rig.begin(true);
    let mut clock = Clock::new(25003);
    rig.signed(&mut attempt, Kind::Micro, &mut clock);
    let signed = attempt.pending_block().unwrap().clone();
    assert_eq!(signed.header().common().previous_hash, original.0);
    let hash = signed.hash().unwrap();
    let report = rig
        .importer
        .import_block(signed.encode().unwrap(), 1_000_000)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(report.accepted[0].hash, hash);
    let received = durable(&node);
    assert_eq!(received.status.tip, Some(hash));
    assert_eq!(
        received.event.as_ref().unwrap().context.origin,
        publication::Origin::Received
    );
    let error = rig.rejected(&mut attempt, &mut clock);
    obsolete(&error);
    assert_eq!(attempt.retry(), Err(error));
    assert!(attempt.accepted_micro().is_none());
    assert_eq!(attempt.parent(), original);
    assert_eq!(durable(&node), received);
    assert!(!rig.importer.recovery_required());
    drop(attempt);
    rig.close().await;
}

#[tokio::test]
async fn stale_eoe_key_preserves_accepted_micro_receipt_and_received_key_publication() {
    let node = eoe_node();
    let before = durable(&node);
    let mut rig = Rig::new(&node, true);
    let mut attempt = rig.begin(true);
    let mut clock = Clock::new(25003);
    rig.signed(&mut attempt, Kind::Key, &mut clock);
    let micro = attempt.accepted_micro().unwrap().clone();
    assert_eq!(attempt.parent(), micro.hash);
    assert_eq!(
        micro.outcome,
        ae_sync::chain::Outcome::Committed {
            revision: before.status.revision + 1,
        }
    );
    let view = node.db.view().unwrap();
    assert_eq!(view.status().tip, Some(micro.hash));
    let micro_event = view
        .hyperchain_event(before.status.revision + 1)
        .unwrap()
        .unwrap();
    assert_eq!(micro_event.context.origin, publication::Origin::Created);
    drop(view);
    let signed = attempt.pending_block().unwrap().clone();
    let Block::Key(key) = &signed else { panic!() };
    assert!(key.end_of_epoch);
    assert_eq!(key.common.previous_hash, micro.hash.0);
    let hash = signed.hash().unwrap();
    let report = rig
        .importer
        .import_block(signed.encode().unwrap(), 1_000_000)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(report.accepted[0].hash, hash);
    let received = durable(&node);
    assert_eq!(received.status.tip, Some(hash));
    assert_eq!(received.status.revision, before.status.revision + 2);
    assert_eq!(
        received.event.as_ref().unwrap().context.origin,
        publication::Origin::Received
    );
    let error = rig.rejected(&mut attempt, &mut clock);
    obsolete(&error);
    assert_eq!(attempt.accepted_micro(), Some(&micro));
    assert_eq!(attempt.parent(), micro.hash);
    assert_eq!(attempt.retry(), Err(error));
    assert_eq!(attempt.accepted_micro(), Some(&micro));
    assert_eq!(durable(&node), received);
    let view = node.db.view().unwrap();
    assert_eq!(
        view.hyperchain_event(before.status.revision + 1).unwrap(),
        Some(micro_event)
    );
    assert_eq!(view.require_block(hash).unwrap(), signed);
    drop(view);
    assert!(!rig.importer.recovery_required());
    drop(attempt);
    rig.close().await;
}
