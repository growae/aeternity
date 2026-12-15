use super::*;
use crate::channel::{history::index::Index, report::replay};

#[test]
fn closure_audits_require_execution_evidence_and_share_one_read_budget() {
    use ae_tx::{ChannelTransaction, TransactionLeaf, channels::Operation};
    use ae_types::{AccountPublicKey, Id, IdTag};
    let channel = channel_id();
    for mutual in [true, false] {
        let (mut db, parent, old) = prepared(channel);
        let view = View::load(db.clone()).unwrap();
        let mut tx = Transaction::new(TransactionLeaf::Channel(Box::new(
            ChannelTransaction::new(
                if mutual {
                    Operation::CloseMutual {
                        channel,
                        from: Id::new(IdTag::Account, [1; 32]),
                        initiator_amount: 1.into(),
                        responder_amount: 1.into(),
                    }
                } else {
                    Operation::Settle {
                        channel,
                        from: AccountPublicKey([1; 32]),
                        initiator_amount: 1.into(),
                        responder_amount: 1.into(),
                    }
                },
                0.into(),
                1.into(),
                0.into(),
                Default::default(),
            )
            .unwrap(),
        )));
        let template = view
            .transaction(hash(&fixture()["transactions"][6]["hash"]))
            .unwrap()
            .unwrap();
        assert!(!template.transaction().layers().is_empty());
        for layer in template.transaction().layers() {
            tx = tx.wrap(layer.wrapper().clone(), vec![]);
        }
        let signed = SignedTransaction::new(tx, vec![]);
        let record = Record {
            roots: Roots {
                state: StateRoots::default(),
                names: None,
                oracles: None,
            },
            difficulty: 1.into(),
            fees: 0.into(),
            fraud: false,
            fork: Hash256::ZERO,
        };
        let ae_codec::headers::Header::Key(mut key) = view.require_header(parent).unwrap() else {
            panic!()
        };
        let Block::Micro(mut micro) = view.require_block(old).unwrap() else {
            panic!()
        };
        micro.header.common = key.common.clone();
        micro.header.common.previous_hash = parent.0;
        micro.header.common.previous_key_hash = parent.0;
        micro.header.common.state_hash = record.roots.state.hash().0;
        micro.transactions = vec![signed.clone()];
        let block = Block::Micro(micro);
        let closed_at = block.hash().unwrap();
        db.put(
            repo::key(repo::TRANSACTIONS, signed.hash().0),
            signed.encode(),
        );
        db.put(
            repo::key(repo::LOCATIONS, signed.hash().0),
            closed_at.0.to_vec(),
        );
        key.common.previous_hash = closed_at.0;
        key.common.previous_key_hash = parent.0;
        key.common.state_hash = record.roots.state.hash().0;
        key.common.height += 1;
        let next = Block::Key(key);
        let top = next.hash().unwrap();
        for block in [block, next] {
            let hash = block.hash().unwrap();
            db.put(repo::key(repo::BLOCKS, hash.0), block.encode().unwrap());
            db.put(repo::key(repo::RECORDS, hash.0), record.encode());
            db.put(repo::key(repo::CANONICAL, hash.0), vec![]);
        }
        db.put(
            repo::STATUS.to_vec(),
            Status {
                revision: 7,
                tip: Some(top),
            }
            .encode(),
        );
        // This repository-query fixture does not execute the GA envelope.
        // Without an execution record its presence cannot prove a close.
        let legacy = observation::read(
            &View::load(db.clone()).unwrap(),
            channel,
            &Previous::Unknown,
            Default::default(),
        )
        .unwrap();
        assert!(legacy.status.is_none() && legacy.closed.is_none());
        db.put(repo::key(repo::CHANNEL_EVENTS, closed_at.0), vec![1]);
        let empty = observation::read(
            &View::load(db.clone()).unwrap(),
            channel,
            &Previous::Unknown,
            Default::default(),
        )
        .unwrap();
        assert!(empty.closed.is_none());
        let mut journal = vec![1];
        journal.extend(channel);
        journal.extend(signed.hash().0);
        journal.extend((signed.transaction().leaf().kind().tag() as u16).to_be_bytes());
        db.put(repo::key(repo::CHANNEL_EVENTS, closed_at.0), journal);
        super::watcher_support::check_closing_event(db.clone(), channel, closed_at, top);
        let view = View::load(db.clone()).unwrap();
        db.trace.borrow_mut().clear();
        let observed =
            observation::read(&view, channel, &Previous::Unknown, Default::default()).unwrap();
        let reads = db.trace.borrow().len();
        let closed = observed.closed.unwrap();
        assert!(observed.status.is_none());
        assert_eq!(closed.fields.block, closed_at);
        assert_eq!(closed.transaction, Arc::new(signed.clone()));
        assert_eq!(closed.fields.height, (observed.height - 1).into());
        let mut limits = ObserveLimits::default();
        limits.state.reads.reads = reads - 1;
        assert!(matches!(
            observation::read(&view, channel, &Previous::Unknown, limits),
            Err(ObserveError::ResourceLimit)
        ));
        // Delayed replay stays on the captured branch even after the selected
        // tip and transaction location no longer include its closing block.
        db.put(
            repo::STATUS.to_vec(),
            Status {
                revision: 8,
                tip: Some(parent),
            }
            .encode(),
        );
        db.remove(&repo::key(repo::LOCATIONS, signed.hash().0));
        db.remove(&repo::key(repo::CANONICAL, closed_at.0));
        db.remove(&repo::key(repo::CANONICAL, top.0));
        let moved = View::load(db).unwrap();
        let result = replay::query(
            &moved,
            7,
            replay::metadata(&moved, top).unwrap(),
            channel,
            Index::default(),
            vec![],
        )
        .unwrap();
        assert_eq!(result.notifications.len(), 1);
        let replay::Notification::Closed { report, .. } = &result.notifications[0].0 else {
            panic!()
        };
        assert_eq!(report.fields.block, closed_at);
        assert_eq!(report.transaction.as_ref(), &signed);
    }
}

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
