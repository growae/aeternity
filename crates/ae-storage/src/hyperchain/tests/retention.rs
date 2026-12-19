use super::*;
use crate::gc::worker::{ScanAdmission, ScanPermit};
use ae_chain::{
    hyperchain::candidate,
    repository::{Read, hyperchain::candidate as build, retention::Phase},
};
use ae_crypto::Ed25519SecretKey;
use ae_hyperchain::signing::{Keys, Seal};
use std::collections::BTreeSet;

// Use the runtime's regulated path with immediately available local permits.
#[derive(Debug)]
struct Admission;
impl ScanAdmission for Admission {
    fn acquire(&self) -> Result<Option<Box<dyn ScanPermit>>, repo::Error> {
        Ok(Some(Box::new(())))
    }
    fn cancel(&self) {}
}
fn start(db: &Arc<Database>) -> (GcWorker, GcInfo) {
    let config = repo::retention::Config {
        enabled: true,
        history: 50,
        during_sync: true,
        ..Default::default()
    };
    let worker = GcWorker::spawn_with_scan_admission(
        db.clone(),
        config,
        Default::default(),
        Arc::new(Admission),
    )
    .unwrap();
    let info = until(&worker, |i| {
        i.faulted || (i.version > 0 && !i.state.has_work())
    });
    assert!(
        info.enabled && !info.faulted && info.failures == 0,
        "{info:?}"
    );
    (worker, info)
}

// Extend the unfinalized native ledger with the same fixture validators.
// Calculate from isolated copies of the live cache and parent, then admit the
// resulting block through the owner, just as for a locally created block.
fn append(owner: &Owner<Otp26, Parent>, keys: &mut Keys, height: u64, micro: bool) -> Hash256 {
    let view = owner.database.view().unwrap();
    let parent = view.status().tip.unwrap();
    let leader = owner.cached_leader(&height.into()).unwrap().unwrap();
    let (_, mut state, mut host) = owner.snapshot().unwrap();
    let time = height * 10_000;
    let block = if micro {
        let input = build::Input {
            parent,
            now: i128::from(time - 5_000),
            limits: Default::default(),
        };
        let prepared = build::micro(&view, &owner.config, input, &mut state, &mut host).unwrap();
        Block::Micro(prepared.candidate.signed::<()>(keys, leader).unwrap())
    } else {
        let input = build::KeyInput {
            parent,
            production: candidate::KeyInput {
                miner: leader,
                beneficiary: leader,
                hole: false,
                end_of_epoch: false,
                time,
                release_info: 0,
            },
        };
        let prepared = build::key(&view, &owner.config, input, &mut state, &mut host).unwrap();
        let mut header = prepared.candidate.finish::<()>(time).unwrap();
        let Seal::Found(seal) = keys.seal(&header).unwrap() else {
            panic!("missing fixture validator at {height}");
        };
        header.seal = seal;
        Block::Key(header)
    };
    assert_eq!(block.header().common().height, height);
    owner.insert(&block, 1_000_000, Origin::Created).unwrap();
    let hash = block.hash().unwrap();
    assert_eq!(owner.database.view().unwrap().status().tip, Some(hash));
    hash
}

fn nodes(db: &Database) -> BTreeSet<Hash256> {
    db.view()
        .unwrap()
        .source()
        .prefix(&[repo::NODES], 10_000)
        .unwrap()
        .into_iter()
        .map(|(k, _)| Hash256::try_from(&k[1..]).unwrap())
        .collect()
}

#[test]
fn coalesced_hc_micro_prunes_at_key_height_and_advances_after_reopen() {
    let path = Temp::new();
    let (db, config) = setup(&path);
    let owner = Owner::start(db.clone(), config.clone(), Parent::default()).unwrap();
    let (worker, mut info) = start(&db);
    let mut keys = Keys::new([12, 13, 14].map(|n| Ed25519SecretKey::from_seed(&key(n))));
    let mut still_below_history = || {
        let revision = db.view().unwrap().status().revision;
        info = until(&worker, |next| next.version > info.version);
        assert_eq!(info.observed_revision, revision);
        assert!(
            info.enabled && !info.faulted && info.failures == 0,
            "{info:?}"
        );
        assert_eq!(info.state.epoch, 0);
    };
    for row in DATA["rows"][0]["rows"].as_array().unwrap() {
        owner
            .insert(&block(row), 1_000_000, Origin::Gossip)
            .unwrap();
        still_below_history();
    }
    for height in 7..49 {
        append(&owner, &mut keys, height, false);
        still_below_history();
    }
    let key49 = append(&owner, &mut keys, 49, false);
    still_below_history();
    let micro50 = append(&owner, &mut keys, 50, true);
    still_below_history();

    // A changed PoS top does not generate the conductor's PoW GC offer.
    let key50 = append(&owner, &mut keys, 50, false);
    still_below_history();
    let micro51 = append(&owner, &mut keys, 51, true);
    still_below_history();
    let held = db.view().unwrap();
    let status = held.status();
    let checkpoint = held.hyperchain_checkpoint().unwrap();
    assert_eq!(held.retention().unwrap().epoch, 0);
    let mut old_scan = held
        .scan_state(config.identity.genesis, Default::default())
        .unwrap();

    // Independently enumerate the complete expected physical set before GC.
    // Key 49 is the predecessor anchor. These four blocks cover heights 49–51.
    let before = nodes(&db);
    let mut expected = BTreeSet::new();
    for hash in [key49, micro50, key50, micro51] {
        let roots = held.require_record(hash).unwrap().roots;
        for root in roots.array().into_iter().flatten() {
            expected.extend(
                Trie::from_root(Some(root), held.source().clone())
                    .unwrap()
                    .reachable_nodes()
                    .unwrap()
                    .nodes()
                    .keys()
                    .copied(),
            );
        }
    }
    assert!(expected.is_subset(&before) && expected.len() < before.len());
    assert!(worker.set_enabled(false));
    assert!(!worker.maybe_collect_selected_generation().unwrap());
    assert!(!worker.set_enabled(true));
    let version = worker.info().version;
    db.wake_gc();
    until(&worker, |i| i.version > version);
    assert_eq!(db.gc_state().unwrap().epoch, 0);
    assert!(worker.maybe_collect_selected_generation().unwrap());
    let done = until(&worker, |i| i.faulted || i.state.phase == Phase::Complete);
    assert!(!done.faulted && done.enabled, "{done:?}");
    assert_eq!(done.state.epoch, 1);
    assert_eq!(done.state.height, 50);
    assert_eq!(done.state.floors, [50; 8]);
    let scans = done.state.scans.as_ref().unwrap();
    assert_eq!((scans.rows, scans.pending), (8, 0));
    assert_eq!(scans.completed_wave, scans.wave);
    assert!(scans.visits > 0);
    assert_eq!(done.state.nodes as usize, expected.len());
    assert_eq!(done.state.removed as usize, before.len() - expected.len());
    assert_eq!(nodes(&db), expected);
    while !old_scan.is_complete() {
        old_scan.next_page(Default::default()).unwrap();
    }
    assert_eq!(held.retention().unwrap().epoch, 0);
    drop(old_scan);
    drop(held);
    worker.shutdown().unwrap();
    db.validate_gc().unwrap();
    drop(owner);
    drop(db);

    let db = Arc::new(
        Database::open_with_config(&path.0, config.identity.clone(), read_config()).unwrap(),
    );
    let (worker, resumed) = start(&db);
    assert_eq!(resumed.state, done.state);
    assert!(resumed.enabled && !resumed.faulted && resumed.failures == 0);
    assert_eq!(nodes(&db), expected);
    let view = db.view().unwrap();
    let scopes = view.source().prefix(&[repo::GC_SCOPES], 9).unwrap();
    assert_eq!(scopes.len(), 8);
    for (tree, (scope, _)) in scopes.into_iter().enumerate() {
        let mut expected_key = repo::key(repo::GC_SCOPES, done.state.epoch.to_be_bytes());
        expected_key.extend(key50.0);
        expected_key.push(tree as u8);
        assert_eq!(scope, expected_key);
    }
    assert_eq!(view.status(), status);
    assert_eq!(view.hyperchain_checkpoint().unwrap(), checkpoint);
    assert_eq!(view.canonical_key(49).unwrap(), Some(key49));
    assert_eq!(view.canonical_key(50).unwrap(), Some(key50));
    assert!(matches!(
        view.trees(key49, Default::default()),
        Err(repo::Error::Pruned {
            height: 49,
            floor: 50
        })
    ));
    for hash in [micro50, key50, micro51] {
        let trees = view.trees(hash, Default::default()).unwrap();
        assert_eq!(
            repo::Roots::of(&trees),
            view.require_record(hash).unwrap().roots
        );
    }
    view.verify_tip().unwrap();
    let owner = Owner::start(db.clone(), config, Parent::default()).unwrap();
    let key51 = append(&owner, &mut keys, 51, false);
    let revision = db.view().unwrap().status().revision;
    let next = until(&worker, |i| {
        i.version > resumed.version && i.observed_revision == revision
    });
    assert!(next.enabled && !next.faulted && next.failures == 0);
    assert_eq!(next.state, done.state);
    let after = db.view().unwrap();
    assert_eq!(after.canonical_key(51).unwrap(), Some(key51));
    after.verify_tip().unwrap();
    worker.shutdown().unwrap();
}
