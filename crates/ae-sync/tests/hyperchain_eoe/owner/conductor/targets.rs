use super::*;
use ae_hyperchain::parent_connector::fetch::{Backend, BackendError, Context, Query, Remote};

struct ParentChain(ParentBackend);
impl Backend for ParentChain {
    fn fetch(
        &self,
        host: usize,
        query: &Query,
        seed: &[u8; 16],
        context: &Context,
    ) -> Result<Remote, BackendError> {
        // Native early target heights are signed. This isolated parent has no
        // negative blocks; absence must not masquerade as a backend outage.
        if matches!(query, Query::Height(h) if h < &BigInt::from(0)) {
            return Ok(Remote::NotFound);
        }
        self.0.fetch(host, query, seed, context)
    }
}

fn automatic(node: &Node, producing: bool) -> Conductor<Otp26> {
    Conductor::start(
        node.db.clone(),
        node.config.clone(),
        [12, 13, 14]
            .into_iter()
            .map(|n| {
                let k = signer(n);
                (k.public_key(), k)
            })
            .collect(),
        config(node, producing),
        Arc::new(ParentChain(ParentBackend {
            missing: AtomicBool::new(false),
        })),
    )
    .unwrap()
}
fn cached(c: &Conductor<Otp26>, height: u64) -> bool {
    matches!(
        c.parent().snapshot().cache.blocks().get(&height.into()),
        Some(parent_cache::Entry::Block(_))
    )
}

#[tokio::test]
async fn micro_tip_rebuilds_the_key_anchor_on_cache_replacement_and_database_reopen() {
    for index in [1, 3, 5] {
        let mut node = Node::new(index);
        let mut c = automatic(&node, false);
        wait(|| cached(&c, 16));
        let blocks = node.blocks();
        let Block::Micro(micro) = &blocks[0] else {
            panic!("initial micro before key one")
        };
        assert_eq!(micro.header.common.height, 1);
        c.importer()
            .import_block(blocks[0].encode().unwrap(), 1_000_000)
            .unwrap()
            .wait()
            .await
            .unwrap();
        node.check(0);
        let status = node.db.view().unwrap().status();
        assert_eq!(node.db.view().unwrap().canonical_key(1).unwrap(), None);
        let generation = ae_hyperchain::parent_cache::ChildTop {
            hash: ae_types::Hash256(micro.header.common.previous_key_hash),
            height: 0.into(),
        };
        let old = c.parent();
        old.request_stop();
        let end = Instant::now() + Duration::from_secs(10);
        while c.status().consensus.cache_generation < 2 || !cached(&c, 16) {
            assert!(Instant::now() < end, "{:?}", c.status());
            c.step(1_000_000, Instant::now()).unwrap();
            c.take_output();
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(old.is_closed());
        assert!(!old.same_runtime(&c.parent()));
        assert_eq!(c.parent().snapshot().cache.child_top(), &generation);
        assert_eq!(node.db.view().unwrap().status(), status);
        drop(shutdown(c));
        let weak = Arc::downgrade(&node.db);
        node = node.reopen();
        assert!(weak.upgrade().is_none());
        assert_eq!(node.db.view().unwrap().status(), status);
        let c = automatic(&node, false);
        wait(|| cached(&c, 16));
        assert_eq!(c.parent().snapshot().cache.child_top(), &generation);
        c.importer()
            .import_block(blocks[1].encode().unwrap(), 1_000_000)
            .unwrap()
            .wait()
            .await
            .unwrap();
        node.check(1);
        drop(shutdown(c));
    }
}

#[test]
fn ordinary_startup_fetches_contract_targets_and_produces_across_epoch_changes() {
    for index in [1, 3, 5] {
        let mut node = Node::new(index);
        // Production uses the controlled clock, but EOE negotiation has real
        // timers. This live-thread integration must not require every voting
        // round to finish inside the byte-fixture profile's four milliseconds.
        node.config.rules.consensus.child_block_time = 1000.into();
        let mut c = automatic(&node, true);
        wait(|| cached(&c, 16));
        let mut wall = 1000;
        let mut clock = Instant::now();
        let end = clock + Duration::from_secs(30);
        let mut keys = vec![];
        let mut eoe = 0;
        while keys.len() < 7 {
            assert!(Instant::now() < end, "stalled {:?}", c.status());
            tick(&mut c, &mut wall, &mut clock);
            if let Some(output) = c.take_output() {
                let Output::Attempt(done) = output else {
                    panic!("{output:?}")
                };
                if let production::Outcome::Produced { key, is_eoe, .. } = done.outcome {
                    keys.push(key.hash);
                    eoe += usize::from(is_eoe);
                }
            }
        }
        assert!(
            eoe >= 2,
            "profile {index}, epochs {eoe}, wall {wall}, produced {:?}, status {:?}",
            keys.iter()
                .map(|hash| {
                    let Block::Key(header) = node.db.view().unwrap().require_block(*hash).unwrap()
                    else {
                        panic!()
                    };
                    (
                        header.common.height,
                        header.time,
                        header.hole,
                        header.end_of_epoch,
                    )
                })
                .collect::<Vec<_>>(),
            c.status()
        );
        // Committed top delivery must drive new queries and real connector
        // requests; there are no injected target heights or parent posts.
        while !cached(&c, 26) {
            assert!(
                Instant::now() < end,
                "target delivery stalled {:?}",
                c.status()
            );
            tick(&mut c, &mut wall, &mut clock);
            c.take_output();
        }
        assert!(cached(&c, 21));
        for hash in keys {
            let Block::Key(key) = node.db.view().unwrap().require_block(hash).unwrap() else {
                panic!()
            };
            ae_hyperchain::signing::verify_key(&key).unwrap();
        }
        let report = shutdown(c);
        assert!(report.owner.errors.is_empty());
    }
}

#[tokio::test]
async fn passive_imports_advance_live_target_fetches_and_restart_at_committed_tip() {
    let node = Node::new(6);
    let mut c = automatic(&node, false);
    wait(|| cached(&c, 16));
    // No manual cache warm-up: received validation acquires its own missing
    // entropy through the parent service before retrying the same snapshot.
    for (i, b) in node.blocks().into_iter().enumerate() {
        c.importer()
            .import_block(b.encode().unwrap(), 1_000_000)
            .unwrap()
            .wait()
            .await
            .unwrap();
        node.check(i);
    }
    let end = Instant::now() + Duration::from_secs(10);
    while !cached(&c, 26) {
        assert!(Instant::now() < end);
        c.step(1_000_000, Instant::now()).unwrap();
        assert!(c.take_output().is_none());
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(c.status().attempts, 0);
    shutdown(c);
    let c = automatic(&node, false);
    wait(|| cached(&c, 26) && cached(&c, 6));
    assert_eq!(c.parent().snapshot().cache.child_top().height, 7.into());
    shutdown(c);
}
