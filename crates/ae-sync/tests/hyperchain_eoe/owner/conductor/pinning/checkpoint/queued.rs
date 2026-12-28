use super::*;

fn constrained(node: &Node, wallet: &Wallet) -> Conductor<Otp26> {
    configured(node, wallet, |cfg| {
        cfg.parent.pins.as_mut().unwrap().service.maximum_pending = 1;
    })
}

fn posts(node: &Node) -> Vec<ae_storage::parent_posts::Record> {
    node.db
        .parent_posts()
        .unwrap()
        .records(Default::default())
        .unwrap()
}

const BLOCKER: &[u8] = b"held-sibling-lookup";

fn hold(c: &Conductor<Otp26>, wallet: &Wallet) -> parent_pins::Request {
    wallet.mode.store(4, Ordering::Release);
    let seen = wallet.lookups.lock().unwrap().len();
    let request = c.parent_pins().unwrap().request(BLOCKER).unwrap();
    wait(|| wallet.lookups.lock().unwrap().len() > seen);
    request
}

// A sibling GET occupies the worker. If another probe wins the single
// waiting slot, release the old GET and wait for that probe to take its
// place. Busy then proves the agent's job is queued behind the held GET.
fn stop_queued(c: Conductor<Otp26>, wallet: &Wallet, mut blocker: parent_pins::Request) {
    let pins = c.parent_pins().unwrap();
    wait(|| {
        let seen = wallet.lookups.lock().unwrap().len();
        match pins.request(BLOCKER) {
            Err(parent_pins::Error::Busy) => true,
            Ok(next) => {
                blocker = next;
                wait(|| wallet.lookups.lock().unwrap().len() > seen);
                false
            }
            Err(error) => panic!("{error:?}"),
        }
    });
    assert!(blocker.try_result().is_none());
    stop_unsubmitted(c);
    assert_eq!(blocker.try_result(), Some(Err(parent_pins::Error::Closed)));
}

fn stop_unsubmitted(c: Conductor<Otp26>) {
    let exit = shutdown(c).pinning.take().unwrap().unwrap();
    assert!(
        exit.retained
            .iter()
            .chain(&exit.outputs)
            .flat_map(|r| &r.effects)
            .any(|e| matches!(
                e,
                pinning::Effect::Parent(parent_pins::posting::Outcome::NotSubmitted(
                    parent_pins::posting::Failure::Local(parent_pins::Error::Closed)
                ))
            ))
    );
}

async fn finish(node: Node, wallet: &Wallet) {
    let mut c = configured(&node, wallet, |_| {});
    let mut reports = vec![];
    settled(
        &mut c,
        &mut reports,
        node.db.view().unwrap().status().revision,
    );
    remaining(&node, &mut c, 6, &mut reports).await;
    drop(shutdown(c));
    let posted = wallet.posted.lock().unwrap();
    assert_eq!(posted.len(), 1);
    let tx = &posted[0];
    let hash = api::encode(ApiType::TxHash, &tx.hash().0);
    let records = posts(&node);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].transaction, tx.encode());
    assert_eq!(records[0].response.as_deref(), Some(hash.as_bytes()));
    let children = stored_children(&node);
    assert_eq!(children.len(), 2);
    assert!(
        children
            .iter()
            .all(|r| r.intent.parent_hash == hash.as_bytes())
    );
    let checkpoint = saved(&node);
    assert!(checkpoint.pending.is_none());
    assert_eq!(checkpoint.consumed, node.db.view().unwrap().status());
    assert!(!checkpoint.state.enabled);
}

#[tokio::test]
async fn cancelled_queued_first_post_remains_prepared_across_reopen() {
    resume_first(true).await;
}

#[tokio::test]
async fn cancelled_nonce_read_preserves_the_first_parent_post() {
    resume_first(false).await;
}

async fn resume_first(queued: bool) {
    let node = Node::new(0);
    let wallet = Wallet::new();
    let mut c = constrained(&node, &wallet);
    prefix(&node, &mut c, &mut vec![], 5).await;
    let blocker = if queued {
        Some(hold(&c, &wallet))
    } else {
        wallet.mode.store(6, Ordering::Release);
        None
    };
    within(
        c.importer()
            .import_block(node.blocks()[5].encode().unwrap(), 1_000_000)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    wait(|| {
        saved(&node)
            .pending
            .is_some_and(|p| p.operation.post.is_some())
    });
    let before = saved(&node);
    assert_eq!(before.pending.as_ref().unwrap().operation.parent, None);
    if let Some(blocker) = blocker {
        stop_queued(c, &wallet, blocker);
    } else {
        wait(|| {
            wallet
                .lookups
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.ends_with("/next-nonce"))
        });
        stop_unsubmitted(c);
    }
    let reads = wallet.lookups.lock().unwrap().len();
    assert_eq!(wallet.requests.load(Ordering::Acquire), reads);
    assert!(wallet.posted.lock().unwrap().is_empty() && posts(&node).is_empty());
    assert_eq!(saved(&node), before, "unsubmitted spend was consumed");
    wallet.mode.store(0, Ordering::Release);
    let node = node.reopen();
    assert_eq!(saved(&node), before);
    finish(node, &wallet).await;
    assert_eq!(wallet.requests.load(Ordering::Acquire), reads + 3);
}

pub(super) async fn reconcile(node: Node, wallet: &Wallet) {
    let before = saved(&node);
    let reserved = posts(&node);
    assert_eq!(reserved.len(), 1);
    assert!(reserved[0].response.is_none());
    wallet.mode.store(4, Ordering::Release);
    let mut c = constrained(&node, wallet);
    wait(|| wallet.lookups.lock().unwrap().len() == 1);
    let initial = c.pinning().unwrap();
    initial.request_stop();
    wait(|| !initial.status().running);
    assert_eq!(initial.status().failure, Some(pinning::Error::Cancelled));
    assert_eq!(saved(&node), before);
    let blocker = hold(&c, wallet);
    wait(|| {
        c.step(1_000_000, Instant::now()).unwrap();
        while c.take_output().is_some() {}
        c.status().consensus.pinning_generation == 2
    });
    stop_queued(c, wallet, blocker);
    let reads = wallet.lookups.lock().unwrap().len();
    assert_eq!(wallet.requests.load(Ordering::Acquire), reads + 2);
    assert_eq!(posts(&node), reserved);
    let node = node.reopen();
    assert_eq!(saved(&node), before, "queued reconciliation was consumed");
    assert!(stored_children(&node).is_empty());
    wallet.mode.store(5, Ordering::Release);
    finish(node, wallet).await;
    assert_eq!(wallet.requests.load(Ordering::Acquire), reads + 4);
}
