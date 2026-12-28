use super::*;

#[derive(Clone)]
struct PinView {
    entropy: Host,
    tx: Vec<u8>,
    proof: cb::Pin,
    selected: Vec<u8>,
}
impl cb::Host for PinView {
    type Error = Unavailable;
    fn is_operational(_: &Unavailable) -> bool {
        true
    }
    fn entropy(&mut self, epoch: &BigInt) -> Result<Option<Vec<u8>>, Unavailable> {
        self.entropy.entropy(epoch)
    }
    fn pin(&mut self, hash: &[u8]) -> Result<Option<cb::Pin>, Unavailable> {
        assert_eq!(hash, self.tx);
        Ok(Some(self.proof.clone()))
    }
    fn key_hash(&mut self, height: &BigInt) -> Result<Option<Vec<u8>>, Unavailable> {
        assert_eq!(height, &self.proof.child_height);
        Ok(Some(self.selected.clone()))
    }
}

fn decode(row: &J) -> Block {
    Block::decode(
        &bytes(&row["block"]),
        DecodeConfig {
            mode: HeaderMode::Hyperchain,
            ..Default::default()
        },
    )
    .unwrap()
}
fn input(db: &Database, row: &J) -> PinView {
    let p = &row["parent_pin"];
    let child_height = p["height"].as_str().unwrap().parse().unwrap();
    let selected = db
        .view()
        .unwrap()
        .hyperchain_key_hash(&child_height)
        .unwrap()
        .unwrap();
    PinView {
        entropy: Host::default(),
        tx: bytes(&p["transaction_hash"]),
        proof: cb::Pin {
            epoch: p["epoch"].as_str().unwrap().parse().unwrap(),
            child_height,
            child_hash: bytes(&p["hash"]),
            parent_height: p["parent_height"].as_str().unwrap().parse().unwrap(),
        },
        selected: selected.0.to_vec(),
    }
}

// The two original histories share the proof transaction. Its inclusion at
// parent height 13 earns the award. Height 14 misses the end of the window.
#[test]
fn changed_parent_inclusion_replaces_the_selected_pin_award_after_reopen() {
    let corpus: J =
        serde_json::from_str(include_str!("../../../fixtures/erlang_hc_pinned.json")).unwrap();
    let paid = &corpus["rows"][6];
    let missed = &corpus["rows"][8];
    assert_eq!(
        paid["parent_pin"]["transaction_hash"],
        missed["parent_pin"]["transaction_hash"]
    );
    assert_eq!(paid["parent_pin"]["parent_height"], "13");
    assert_eq!(missed["parent_pin"]["parent_height"], "14");
    assert_eq!(paid["rows"][10]["pin"]["accepted"], true);
    assert_eq!(missed["rows"][10]["pin"]["accepted"], false);
    let mut prefix = paid.clone();
    prefix["rows"].as_array_mut().unwrap().truncate(10);
    assert_eq!(
        prefix["rows"].as_array().unwrap(),
        &missed["rows"].as_array().unwrap()[..10]
    );
    let common = decode(&prefix["rows"][9]).hash().unwrap();
    for (case, (profile, first, second)) in [
        ("profile", paid, missed),
        ("profile", missed, paid),
        ("repeat_profile", paid, missed),
        ("repeat_profile", missed, paid),
    ]
    .into_iter()
    .enumerate()
    {
        let path = Directory::new("pin-fork", case);
        let mut cfg = None;
        let mut writer = None;
        walk_corpus(&corpus, profile, &prefix, |s| {
            let owner = writer.get_or_insert_with(|| {
                let c = config(&s);
                let db = open(&path, &c);
                bootstrap(&db, &c, &s);
                cfg = Some(c.clone());
                Owner::start(db, c, Host::default()).unwrap()
            });
            owner
                .insert(s.block, s.rules.now_ms, Origin::Gossip)
                .unwrap();
        });
        drop(writer);
        let cfg = cfg.unwrap();
        let branch = |row: &J| {
            (10..13)
                .map(|i| decode(&row["rows"][i]))
                .collect::<Vec<_>>()
        };
        let old = branch(first);
        let next = branch(second);
        let hashes =
            |blocks: &[Block]| blocks.iter().map(|b| b.hash().unwrap()).collect::<Vec<_>>();
        let original = hashes(&old);
        let replacement = hashes(&next);
        let original_revision = {
            let db = open(&path, &cfg);
            assert_eq!(db.view().unwrap().status().tip, Some(common));
            let owner = Owner::start(db.clone(), cfg.clone(), input(&db, first)).unwrap();
            for (i, block) in old.iter().enumerate() {
                owner.insert(block, 1_000_000, Origin::Gossip).unwrap();
                check_stored(&db, block, &first["rows"][10 + i]);
            }
            db.view().unwrap().status().revision - 2
        };
        let side_revision = {
            let db = open(&path, &cfg);
            let owner = Owner::start(db.clone(), cfg.clone(), input(&db, second)).unwrap();
            for (i, block) in next.iter().take(2).enumerate() {
                let receipt = owner.insert(block, 1_000_000, Origin::Gossip).unwrap();
                assert_eq!(receipt.change().new_tip, original[2]);
                assert!(receipt.change().detached.is_empty());
                assert!(receipt.change().attached.is_empty());
                let v = db.view().unwrap();
                assert!(!v.is_canonical(replacement[i]).unwrap());
                check(
                    &v.trees(replacement[i], Default::default()).unwrap(),
                    &second["rows"][10 + i]["trees"],
                );
            }
            db.view().unwrap().status().revision - 1
        };
        {
            let db = open(&path, &cfg);
            let before = db.view().unwrap();
            let owner = Owner::start(db.clone(), cfg.clone(), input(&db, second)).unwrap();
            let receipt = owner.insert(&next[2], 1_000_000, Origin::Gossip).unwrap();
            let change = receipt.change();
            assert_eq!(change.ancestor, Some(common));
            assert_eq!(
                change.detached,
                original.iter().copied().rev().collect::<Vec<_>>()
            );
            assert_eq!(change.attached, replacement);
            assert_eq!(before.status().tip, Some(original[2]));
            check_stored(&db, &next[2], &second["rows"][12]);
        }
        let db = open(&path, &cfg);
        check_stored(&db, &next[2], &second["rows"][12]);
        let view = db.view().unwrap();
        assert_eq!(
            view.hyperchain_key_hash(&6.into()).unwrap(),
            Some(replacement[0])
        );
        for (row, revision, ids, selected) in [
            (first, original_revision, &original, false),
            (second, side_revision, &replacement, true),
        ] {
            let events = view.hyperchain_event(revision).unwrap().unwrap().events;
            assert_eq!(
                normalize(&block::events(events)),
                normalize(&row["rows"][10]["events"])
            );
            for (i, hash) in ids.iter().enumerate() {
                assert_eq!(view.is_canonical(*hash).unwrap(), selected);
                let state = view.trees(*hash, Default::default()).unwrap();
                check(&state, &row["rows"][10 + i]["trees"]);
                finalized::check_calls(&state, &row["rows"][10 + i]);
            }
        }
    }
}
