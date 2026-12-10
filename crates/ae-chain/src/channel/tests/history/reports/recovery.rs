use super::*;
use crate::channel::{history::index::Index, report::replay};

#[test]
fn eventless_replay_uses_observed_ancestry_and_preserves_cached_wrappers() {
    let channel = channel_id();
    let mut detached_hash_wins = 0;
    for seed in 0..16 {
        let (mut db, observed, older) = prepared_at(channel, 4, seed);
        let view = View::load(db.clone()).unwrap();
        let Block::Micro(block) = view.require_block(older).unwrap() else {
            panic!("microblock")
        };
        let paid = block
            .transactions
            .iter()
            .rev()
            .find(|signed| {
                matches!(signed.transaction().leaf(), ae_tx::TransactionLeaf::Channel(tx)
                if tx.operation().channel() == Some(channel))
                    && matches!(
                        signed.transaction().layers().first().map(|l| l.wrapper()),
                        Some(ae_tx::Wrapper::PayingFor(_))
                    )
            })
            .unwrap();
        let mut f = fixture();
        f["header_seed"] = json!(seed);
        let (_, hashes) = graph(&f, 6);
        let detached = hashes[5];
        let detached_tx = hash(&f["transactions"][11]["hash"]);
        let height = view.require_header(older).unwrap().common().height;
        assert_eq!(
            view.require_header(detached).unwrap().common().height,
            height
        );
        let mut index = Index::default();
        index
            .record(channel, height.into(), older, &[paid.hash()])
            .unwrap();
        index
            .record(channel, height.into(), detached, &[detached_tx])
            .unwrap();
        if detached > older {
            detached_hash_wins += 1;
            assert_eq!(
                index.latest(channel).unwrap().unwrap().entry.block,
                detached
            );
        }
        let top = replay::metadata(&view, observed).unwrap();
        let result = replay::query(&view, 5, top, channel, index, vec![]).unwrap();
        let selected = result.status.unwrap().latest.unwrap();
        assert_eq!(selected.block, older);
        assert_eq!(selected.transaction.as_ref(), paid);
        assert_eq!(
            result
                .index
                .at_block(channel, &height.into(), older)
                .unwrap()
                .unwrap()
                .transaction,
            paid.hash()
        );
        // A queued publication remains bound to its original branch after the
        // selected tip and current transaction locations have moved elsewhere.
        db.put(
            repo::STATUS.to_vec(),
            Status {
                revision: 7,
                tip: Some(detached),
            }
            .encode(),
        );
        db.remove(&repo::key(repo::CANONICAL, older.0));
        db.remove(&repo::key(repo::LOCATIONS, paid.hash().0));
        let moved = View::load(db).unwrap();
        let delayed = replay::query(&moved, 5, top, channel, result.index, vec![]).unwrap();
        let selected = delayed.status.unwrap().latest.unwrap();
        assert_eq!(selected.block, older);
        assert_eq!(selected.transaction.as_ref(), paid);
    }
    assert!(detached_hash_wins > 0);
}
