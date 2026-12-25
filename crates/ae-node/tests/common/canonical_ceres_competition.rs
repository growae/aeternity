// Both signed suffixes stay in the database. Equal work keeps the previous
// leader, including any of its microblocks. Only detached transactions return
// to the pool. A transaction seen solely on a side branch stays unlocated.
use super::*;

const MAPS: usize = 0;
const NAMES: usize = 1;
const START: usize = CUT + 1;

struct Competition<'a> {
    branches: [&'a [J]; 2],
    first: usize,
    leader: usize,
    last: [usize; 2],
    confirmed_through: [usize; 2],
}

fn id(row: &J) -> Hash256 {
    hash(&row["hash"])
}

impl Competition<'_> {
    fn tip(&self) -> Hash256 {
        id(&self.branches[self.leader][self.last[self.leader]])
    }

    fn expect(&mut self, side: usize, index: usize, switch: bool, revision: u64) -> repo::Change {
        let old = self.tip();
        let candidate = &self.branches[side][index];
        let mut detached = vec![];
        let mut attached = vec![];
        let mut requeue = vec![];
        let mut confirm = vec![];
        let mut ancestor = None;
        assert_eq!(index, self.last[side] + 1);
        if switch {
            assert_ne!(self.leader, side);
            for row in self.branches[self.leader][START..=self.last[self.leader]]
                .iter()
                .rev()
            {
                detached.push(id(row));
                requeue.extend(transaction_hashes(row));
            }
            self.leader = side;
        }
        self.last[side] = index;
        if side == self.leader {
            let start = if switch { START } else { index };
            ancestor = Some(id(&self.branches[side][start - 1]));
            let suffix = &self.branches[side][start..=index];
            attached.extend(suffix.iter().map(id));
            for row in suffix.iter().rev() {
                confirm.extend(transaction_hashes(row).into_iter().map(|tx| (tx, id(row))));
            }
            self.confirmed_through[side] = index;
        }
        repo::Change {
            revision,
            inserted: Some(id(candidate)),
            removed: vec![],
            discarded: vec![],
            old_tip: Some(old),
            new_tip: self.tip(),
            ancestor,
            detached,
            attached,
            requeue,
            confirm,
        }
    }

    fn observe(&self, db: &Database) {
        let view = db.view().unwrap();
        let pool = db.pool_view().unwrap();
        assert_eq!(view.status().tip, Some(self.tip()));
        let live = &self.branches[self.leader][..=self.last[self.leader]];
        for h in 200..=204 {
            assert_eq!(view.canonical_key(h).unwrap(), key(live, h));
        }
        let mut ends = BTreeSet::new();
        let mut members = vec![];
        for (side, rows) in self.branches.iter().enumerate() {
            let seen = &rows[..=self.last[side]];
            let end = seen.iter().rev().find(|r| r["kind"] == "key").unwrap();
            if end["height"] != 200 {
                ends.insert(id(end));
            }
            for (i, row) in seen.iter().enumerate().skip(START) {
                let h = id(row);
                let selected = side == self.leader;
                assert!(view.header(h).unwrap().is_some());
                assert_eq!(view.is_canonical(h).unwrap(), selected);
                if let Block::Micro(m) = block(row) {
                    for tx in m.transactions {
                        let t = tx.hash();
                        let expected = if selected {
                            Location::Block(h)
                        } else if i <= self.confirmed_through[side] {
                            members.push(t);
                            Location::Pool
                        } else {
                            Location::Deleted
                        };
                        assert_eq!(pool.location(t).unwrap(), expected, "branch {side} row {i}");
                        assert_eq!(view.location(t).unwrap(), selected.then_some(h));
                        assert_eq!(view.client_location(t).unwrap(), selected.then_some(h));
                        assert_eq!(pool.transaction(t).unwrap().unwrap().encode(), tx.encode());
                    }
                }
            }
        }
        members.sort_unstable();
        assert_eq!(pool.members(32).unwrap(), members);
        let root = id(&live[CUT]);
        if ends.is_empty() {
            ends.insert(root);
        }
        let ends: Vec<_> = ends.into_iter().collect();
        assert_eq!(view.chain_ends(3).unwrap(), ends);
        assert_eq!(view.client_chain_ends(3).unwrap(), ends);
        let proof = view.discovered_proof(root).unwrap();
        let other = 1 - self.first;
        if self.last[other] < START {
            assert!(proof.is_none());
        } else {
            let proof = proof.unwrap();
            assert_eq!(proof.first, block(&self.branches[other][START]).header());
            assert_eq!(
                proof.second,
                block(&self.branches[self.first][START]).header()
            );
        }
    }
}

// The original observer sampled every competing naming row, the first
// eleven shared-map rows and the final key in the long shared-map tail.
fn sampled(side: usize, index: usize) -> bool {
    side == NAMES || index <= 260 || index == 438
}

async fn replay(profile: usize, first: usize) {
    let (maps, names) = histories();
    let lab = lab_for(&maps, Protocol::Ceres);
    let spec = profile::specification(&maps["fate_profiles"][profile]);
    let branches = [&maps, &names].map(|f| f["blocks"].as_array().unwrap().as_slice());
    assert_eq!(branches[0][..=CUT], branches[1][..=CUT]);
    let mut state = Competition {
        branches,
        first,
        leader: first,
        last: [CUT; 2],
        confirmed_through: [CUT; 2],
    };
    let stages = stages(first);
    let mut changes: Vec<repo::Change> = vec![];
    let mut previous = None;
    let mut samples = 0;
    // The final launch checks restoration after the last clean shutdown.
    for stage in stages.iter().copied().map(Some).chain([None]) {
        let (owner, settings) = prepared(&lab, Protocol::Ceres, &spec);
        let db = owner.configured().chain().database().clone();
        let weak = Arc::downgrade(&db);
        if let Some(status) = previous {
            assert_eq!(db.view().unwrap().status(), status);
            assert_eq!(db.events().info().records, 0);
            state.observe(&db);
        }
        let running = owner.launch(settings, || Ok(Default::default())).unwrap();
        let mut handle = running.handle();
        let result = AssertUnwindSafe(async {
            ready(&mut handle).await;
            assert!(handle.connections().is_none());
            if let Some(status) = previous {
                assert_eq!(db.view().unwrap().status(), status);
                assert_eq!(db.events().info().records, 0);
            } else {
                for row in &branches[first][1..=CUT] {
                    import(&handle, &db, row).await;
                }
            }
            state.observe(&db);
            // A new import could reconcile an incompletely restored worker.
            live::check(&handle, &db, &state).await;
            let Some((side, last, switch)) = stage else {
                return;
            };
            for index in state.last[side] + 1..=last {
                let old = db.view().unwrap();
                let expected = state.expect(
                    side,
                    index,
                    switch == Some(index),
                    old.status().revision + 1,
                );
                let mut row = branches[side][index].clone();
                if side != first {
                    row["fork_id"] = branches[side][START]["hash"].clone();
                }
                row["observed_top"] = json!(hex::encode(expected.new_tip.0));
                row["canonical"] = json!(side == state.leader);
                let actual = import(&handle, &db, &row).await;
                assert_eq!(actual, expected, "branch {side} row {index}");
                assert_eq!(old.status().tip, expected.old_tip);
                assert!(old.event(actual.revision).unwrap().is_none());
                for h in &actual.detached {
                    assert!(old.is_canonical(*h).unwrap());
                }
                for h in &actual.attached {
                    assert!(!old.is_canonical(*h).unwrap());
                }
                changes.push(actual);
                if sampled(side, index) {
                    state.observe(&db);
                    live::check(&handle, &db, &state).await;
                    samples += 1;
                }
            }
            db.view().unwrap().verify_tip().unwrap();
        })
        .catch_unwind()
        .await;
        let exit = within(running.shutdown()).await.unwrap();
        let terminal = exit.status();
        let status = db.view().unwrap().status();
        if stage.is_none() {
            assert_eq!(Some(status), previous);
            assert_eq!(db.events().info().records, 0);
        }
        previous = Some(status);
        drop((exit, handle, db));
        assert!(
            terminal.joined && terminal.failure.is_none(),
            "{terminal:?}"
        );
        assert!(weak.upgrade().is_none());
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    }
    let (owner, _) = prepared(&lab, Protocol::Ceres, &spec);
    let db = owner.configured().chain().database();
    let view = db.view().unwrap();
    assert_eq!(view.status(), previous.unwrap());
    view.verify_tip().unwrap();
    state.observe(db);
    assert_eq!(state.last, [438, 265]);
    assert_eq!(changes.len(), 205);
    assert_eq!(samples, 28);
    for c in &changes {
        assert_eq!(view.event(c.revision).unwrap().as_ref(), Some(c));
    }
    assert_eq!(
        db.pool_view().unwrap().members(32).unwrap().len(),
        if first == MAPS { 12 } else { 13 }
    );
    naming::verify(db, &names);
    super::super::verify(db, &maps);
}

#[tokio::test]
async fn maps_first_reclaims_the_lead_profile_0() {
    replay(0, MAPS).await;
}
#[tokio::test]
async fn maps_first_reclaims_the_lead_profile_1() {
    replay(1, MAPS).await;
}
#[tokio::test]
async fn names_first_switches_three_times_profile_0() {
    replay(0, NAMES).await;
}
#[tokio::test]
async fn names_first_switches_three_times_profile_1() {
    replay(1, NAMES).await;
}

type Stage = (usize, usize, Option<usize>);
fn stages(first: usize) -> &'static [Stage] {
    // Last index to import before each reopen and the index at which the
    // original node changed branches. Stop on ties as well as lead changes.
    if first == MAPS {
        &[
            (MAPS, 255, None),
            (NAMES, 262, None),
            (NAMES, 263, Some(263)),
            (MAPS, 257, None),
            (MAPS, 258, Some(258)),
            (NAMES, 265, None),
            (MAPS, 438, None),
        ]
    } else {
        &[
            (NAMES, 252, None),
            (MAPS, 255, None),
            (MAPS, 256, Some(256)),
            (NAMES, 264, None),
            (NAMES, 265, Some(265)),
            (MAPS, 258, None),
            (MAPS, 438, Some(259)),
        ]
    }
}

#[path = "canonical_ceres_live.rs"]
mod live;
#[path = "canonical_ceres_restart.rs"]
mod restart;
