use super::*;

// Prefix length, target, (canonical blocks, retained micros, discarded
// transactions), exact transaction budget, revision after reattachment.
type Cut = (usize, Target, (usize, usize, usize), usize, u64);

pub(super) struct Window {
    pub(super) rows: Vec<J>,
    blocks: Vec<Block>,
    pub(super) payments: J,
    height: u64,
}

impl Window {
    pub(super) fn new(
        opening: J,
        mut fixture: J,
        height: u64,
        count: usize,
        tip: &str,
        state: &str,
    ) -> Self {
        let mut rows = vec![opening];
        rows.append(fixture["rows"].as_array_mut().unwrap());
        assert_eq!(rows.len(), count);
        let last = rows.last().unwrap();
        assert_eq!(last["kind"], "key");
        assert_eq!(last["height"], height);
        assert_eq!(last["hash"], tip);
        assert_eq!(last["state"], state);
        let payments = fixture["payments"].take();
        assert_eq!(payments["end"], height);
        let blocks = rows.iter().map(block).collect();
        Self {
            rows,
            blocks,
            payments,
            height,
        }
    }

    pub(super) fn micro(&self, i: usize) -> Target {
        assert_eq!(self.rows[i]["kind"], "micro");
        Target::Micro(hash(&self.rows[i]["hash"]))
    }

    pub(super) fn key(&self, i: usize) -> Target {
        assert_eq!(self.rows[i]["kind"], "key");
        Target::Key(hash(&self.rows[i]["hash"]))
    }

    pub(super) fn run(
        &self,
        checked: seed::Checked,
        first_complete: u64,
        cuts: &[Cut],
        check: fn(&Database, &[Block], u64),
    ) {
        self.run_with_rollback(checked, first_complete, cuts, check, |_, _, _, _| {});
    }

    pub(super) fn run_with_rollback(
        &self,
        checked: seed::Checked,
        first_complete: u64,
        cuts: &[Cut],
        check: impl Fn(&Database, &[Block], u64),
        after_rollback: impl Fn(&Database, &[Block], usize, usize),
    ) {
        let rows = &self.rows;
        let blocks = &self.blocks;
        let identity = checked.identity().clone();
        let final_cut = cuts.last().unwrap();
        assert_eq!(final_cut.0, rows.len());
        let restored = final_cut.4;
        if let Ok(tip) = std::env::var(READER) {
            assert_eq!(tip, self.height.to_string());
            let path = std::env::current_dir().unwrap();
            assert!(path.join("CURRENT").is_file());
            assert!(
                path.file_name()
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .starts_with("ae-store-unit-")
            );
            let db = Database::open(path, identity).unwrap();
            verify(&db, rows, blocks, &self.payments, restored);
            check(&db, blocks, restored);
            println!("{VERIFIED} {tip}");
            return;
        }
        let directory = Temp::new();
        checked.write_new(&directory.0);
        let mut db = Database::open(&directory.0, identity.clone()).unwrap();
        checked.verify(&db);
        drop(checked);
        let mut inserted = 1;
        for &(end, target, split, budget, revision) in cuts {
            assert!(end >= inserted);
            let prefix = &rows[..end];
            let candidates = &blocks[..end];
            if end > inserted {
                append(&db, &rows[inserted..end], &blocks[inserted..end]);
                drop(db);
                db = Database::open(&directory.0, identity.clone()).unwrap();
                inserted = end;
                check(
                    &db,
                    candidates,
                    revision - 1 - (end - split.0 - split.1) as u64,
                );
                if end == rows.len() {
                    verify(&db, rows, blocks, &self.payments, first_complete);
                }
            }
            let (rolled, change) = recovery::rollback(
                db, &directory, &identity, prefix, candidates, target, split, budget,
            );
            retained(&rolled, prefix, split.0, split.1);
            after_rollback(&rolled, candidates, split.0, split.1);
            db = recovery::restore(rolled, &directory, &identity, prefix, candidates, &change);
            check(&db, candidates, revision);
        }
        verify(&db, rows, blocks, &self.payments, restored);
        drop(db);
        reopen(&directory, self.height);
    }
}

// A height rollback preserves the same-height micros outside the canonical
// branch. Rebuild each complete account map from the retained key.
fn retained(db: &Database, rows: &[J], canonical: usize, count: usize) {
    let view = db.view().unwrap();
    let tip = &rows[canonical - 1];
    assert_eq!(
        view.canonical_key(tip["height"].as_u64().unwrap() + 1)
            .unwrap(),
        None
    );
    if count == 0 {
        return;
    }
    let initial = view.trees(hash(&tip["hash"]), Default::default()).unwrap();
    let mut balances = BTreeMap::from_iter(entries(initial.accounts.tree()));
    for row in &rows[canonical..canonical + count] {
        let state = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        assert_eq!(Roots::of(&state), roots(row));
        for delta in row["accounts"].as_array().unwrap() {
            account(&state.accounts, &delta["key"], &delta["after_state"]);
        }
        advance_accounts(&mut balances, row);
        assert!(
            balances
                .iter()
                .eq(entries(state.accounts.tree()).iter().map(|(k, v)| (k, v)))
        );
    }
}
