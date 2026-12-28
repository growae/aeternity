use super::*;
use ae_hyperchain::{
    parent_block::ParentBlock,
    parent_connector::{Consensus, fetch::Query, runtime},
};
use ae_sync::parent_blocks;

const INFO: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 Early Hints\r\n\r\n";

struct Tops(Arc<Mutex<Vec<ParentBlock>>>);
impl runtime::Sink for Tops {
    fn post(&mut self, block: &ParentBlock) -> Result<(), runtime::SinkError> {
        self.0.lock().unwrap().push(block.clone());
        Ok(())
    }
}

#[test]
fn interim_responses_preserve_parent_quorum_and_unchanged_top_suppression() {
    let parents = [
        Wallet::new(),
        Wallet::with_interim(|_| b"HTTP/1.1 103 Early Hints\r\n\r\n"),
        Wallet::with_interim(|_| INFO),
    ];
    let backend = parent_blocks::Backend::new(
        parents.iter().map(|p| p.node.clone()).collect(),
        Default::default(),
    )
    .unwrap();
    let tops = Arc::new(Mutex::new(Vec::new()));
    let worker = runtime::Runtime::spawn(
        Arc::new(backend),
        parents.len(),
        [0; 16],
        Tops(tops.clone()),
        runtime::Config {
            fetch_interval: None,
            ..Default::default()
        },
    )
    .unwrap();
    let client = worker.client();
    for _ in 0..2 {
        client.check_top().unwrap();
        client.barrier(Duration::from_secs(5)).unwrap();
    }
    let state = client.snapshot();
    let by_height = client.fetch(Query::Height(16.into())).unwrap();
    worker.shutdown().unwrap();
    for p in parents {
        assert_eq!(p.requests.load(Ordering::Acquire), 3);
    }
    assert_eq!(u128::from_be_bytes(state.seed), 2);
    let Some(top) = state.top else {
        panic!("missing consensus top after interim replies: {by_height:?}");
    };
    assert_eq!(top.height, 16.into());
    assert_eq!(top.time, 1600.into());
    assert_eq!(
        top.hash,
        api::encode(ApiType::KeyBlockHash, &key(1016)).as_bytes()
    );
    assert_eq!(tops.lock().unwrap().as_slice(), std::slice::from_ref(&top));
    assert_eq!(
        by_height,
        Consensus::Block {
            block: top,
            node: 2
        }
    );
}

fn post_interim(request: &str) -> &'static [u8] {
    if request.starts_with("POST ") {
        INFO
    } else {
        b""
    }
}

async fn confirm(wallet: Wallet) {
    let node = Node::new(0);
    let mut c = configured(&node, &wallet, |_| {});
    let mut reports = vec![];
    prefix(&node, &mut c, &mut reports, 9).await;
    drop(shutdown(c));
    assert_eq!(wallet.posted.lock().unwrap().len(), 1);
    let tx = wallet.posted.lock().unwrap()[0].clone();
    let hash = api::encode(ApiType::TxHash, &tx.hash().0);
    let node = node.reopen();
    let records = node
        .db
        .parent_posts()
        .unwrap()
        .records(Default::default())
        .unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].transaction, tx.encode());
    assert_eq!(records[0].response.as_deref(), Some(hash.as_bytes()));
    assert_eq!(wallet.requests.load(Ordering::Acquire), 3);
    assert_eq!(
        *wallet.lookups.lock().unwrap(),
        [format!("/v3/transactions/{hash}")]
    );
    let child = children(&reports);
    assert_eq!(child.len(), 2);
    assert_eq!(child[0].0, pinning::ChildKind::Note);
    assert_eq!(child[1].0, pinning::ChildKind::Proof);
    let retained = node
        .db
        .pinning_children()
        .unwrap()
        .records(Default::default())
        .unwrap();
    assert_eq!(retained.len(), 2);
    for (_, tx) in child {
        assert!(retained.iter().any(|r| r.transaction == tx.encode()
            && matches!(
                r.receipt,
                Some(ae_storage::pinning_children::Receipt::Submitted(_))
            )));
    }
}

#[tokio::test]
async fn final_post_after_interim_replies_is_recorded_once() {
    confirm(Wallet::with_interim(post_interim)).await;
}

#[tokio::test]
async fn nonce_post_and_lookup_accept_interim_replies() {
    confirm(Wallet::with_interim(|_| INFO)).await;
}

#[tokio::test]
async fn interim_without_final_post_keeps_submission_unknown() {
    let node = Node::new(0);
    let wallet = Wallet::with_interim(post_interim);
    wallet.mode.store(2, Ordering::Release);
    let mut c = configured(&node, &wallet, |_| {});
    let mut reports = vec![];
    prefix(&node, &mut c, &mut reports, 6).await;
    drop(shutdown(c));
    assert_eq!(wallet.posted.lock().unwrap().len(), 1);
    assert_eq!(wallet.requests.load(Ordering::Acquire), 2);
    assert!(reports.iter().flat_map(|r| &r.effects).any(|e| matches!(
        e,
        pinning::Effect::Parent(parent_pins::posting::Outcome::Unknown { .. })
    )));
    assert!(children(&reports).is_empty());
    let node = node.reopen();
    let records = node
        .db
        .parent_posts()
        .unwrap()
        .records(Default::default())
        .unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].response, None);
}
