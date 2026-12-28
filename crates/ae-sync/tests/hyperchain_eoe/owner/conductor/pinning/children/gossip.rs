use super::*;
use ae_mempool::pool::{Event, Location, PushOutcome};

fn signed(record: &journal::Record) -> ae_types::Hash256 {
    record.signed().unwrap().hash()
}

fn check_receipt(record: &journal::Record, cached: bool, node: &Node) {
    let Some(journal::Receipt::Submitted(submission)) = &record.receipt else {
        panic!("missing child submission");
    };
    let hash = signed(record);
    let location = node.db.pool_view().unwrap().location(hash).unwrap();
    if cached {
        assert_eq!(submission.outcome, PushOutcome::Cached);
        assert_eq!(location, Location::Unknown);
    } else {
        assert_eq!(
            submission.outcome,
            PushOutcome::Accepted {
                hash,
                event: Event::Received,
                inserted: true
            }
        );
        assert_eq!(location, Location::Pool);
    }
}

// Use transactions produced by the real pinning worker. Skipping the note
// can affect the proof nonce, so take its hash from the matching history.
async fn scenario(
    note: Option<ae_types::Hash256>,
    proof: Option<ae_types::Hash256>,
    replace_pool: bool,
) -> (ae_types::Hash256, ae_types::Hash256) {
    let node = Node::new(0);
    let wallet = Wallet::new();
    let mut c = configured(&node, &wallet, |_| {});
    let cache = c.pool().gossip_cache();
    if let Some(hash) = note {
        assert!(!cache.check(hash));
    }
    let mut reports = Vec::new();
    prefix(&node, &mut c, &mut reports, 6).await;
    let kept = records(&node);
    assert_eq!(kept.len(), 1);
    let first = &kept[0];
    assert_eq!(first.intent.kind, journal::Kind::Note);
    if let Some(hash) = note {
        assert_eq!(signed(first), hash);
    }
    check_receipt(first, note.is_some(), &node);
    assert_eq!(cache.stats().unwrap().miss, 1.into());
    assert_eq!(cache.stats().unwrap().hit, u64::from(note.is_some()).into());
    if let Some(hash) = proof {
        assert!(!cache.check(hash));
    }
    if replace_pool {
        let prior = c.pool();
        c.request_pool_restart(1).unwrap();
        super::super::super::pool_supervision::replaced(&mut c, 2);
        assert!(prior.info().joined);
        assert_eq!(
            c.pool().gossip_cache().stats().unwrap(),
            cache.stats().unwrap()
        );
    }
    super::super::checkpoint::remaining(&node, &mut c, 6, &mut reports).await;
    let all = records(&node);
    assert_eq!(all.len(), 2);
    assert!(all.contains(first));
    let last = all
        .iter()
        .find(|r| matches!(r.intent.kind, journal::Kind::Proof(_)))
        .unwrap();
    if let Some(hash) = proof {
        assert_eq!(signed(last), hash);
    }
    check_receipt(last, proof.is_some(), &node);
    assert_eq!(cache.stats().unwrap().miss, 2.into());
    assert_eq!(
        cache.stats().unwrap().hit,
        (u64::from(note.is_some()) + u64::from(proof.is_some())).into()
    );
    let hashes = (signed(first), signed(last));
    drop(shutdown(c));
    let node = node.reopen();
    assert_eq!(records(&node), all);
    let reopened = configured(&node, &wallet, |_| {});
    let checkpoint = node.db.pinning_agent(Default::default()).unwrap().unwrap();
    assert!(checkpoint.pending.is_none() && !checkpoint.state.enabled);
    assert_eq!(checkpoint.consumed, node.db.view().unwrap().status());
    assert_eq!(
        reopened.pool().gossip_cache().stats().unwrap(),
        Default::default()
    );
    drop(shutdown(reopened));
    assert_eq!(wallet.posted.lock().unwrap().len(), 1);
    assert_eq!(wallet.requests.load(Ordering::Acquire), 3);
    assert_eq!(records(&node), all);
    hashes
}

#[tokio::test]
async fn received_child_pins_consult_gossip_once_and_preserve_cached_receipts() {
    let (note, proof) = scenario(None, None, false).await;
    let (_, after_cached_note) = scenario(Some(note), None, false).await;
    scenario(None, Some(proof), true).await;
    scenario(Some(note), Some(after_cached_note), true).await;
}
