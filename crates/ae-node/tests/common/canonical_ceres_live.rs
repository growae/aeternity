// Check the configured worker and the same snapshot queries used by clients.
// The two competing histories share the key at height 200.
use super::*;
use ae_chain::transaction_info::{Error as LookupError, Info};
use ae_mempool::pool::accounts::Limits;
use ae_sync::chain::query::transactions::{Reply, Request};
use std::collections::BTreeMap;

// Per-branch counts in signed transaction order from the original node's
// find_tx_with_location observations. Each branch starts with confirmed or
// detached transactions. A never-selected suffix is still stored by block.
#[derive(Clone, Copy)]
struct Counts {
    confirmed: usize,
    pending: usize,
    stored: usize,
}

const fn counts(confirmed: usize, pending: usize, stored: usize) -> Counts {
    Counts {
        confirmed,
        pending,
        stored,
    }
}

fn observed(state: &Competition<'_>) -> [Counts; 2] {
    let empty = counts(0, 0, 0);
    match (state.first, state.last) {
        (_, [CUT, CUT]) => [empty, empty],
        (MAPS, [255, CUT]) => [counts(5, 0, 0), empty],
        (MAPS, [255, 262]) => [counts(5, 0, 0), counts(0, 0, 12)],
        (MAPS, [255, 263]) => [counts(0, 5, 0), counts(12, 0, 0)],
        (MAPS, [257, 263]) => [counts(0, 5, 1), counts(12, 0, 0)],
        (MAPS, [258, 263]) => [counts(6, 0, 0), counts(0, 12, 0)],
        (MAPS, [258 | 438, 265]) => [counts(6, 0, 0), counts(0, 12, 1)],
        (NAMES, [CUT, 252]) => [empty, counts(2, 0, 0)],
        (NAMES, [255, 252]) => [counts(0, 0, 5), counts(2, 0, 0)],
        (NAMES, [256, 252]) => [counts(5, 0, 0), counts(0, 2, 0)],
        (NAMES, [256, 264]) => [counts(5, 0, 0), counts(0, 2, 11)],
        (NAMES, [256, 265]) => [counts(0, 5, 0), counts(13, 0, 0)],
        (NAMES, [258, 265]) => [counts(0, 5, 1), counts(13, 0, 0)],
        (NAMES, [259 | 438, 265]) => [counts(6, 0, 0), counts(0, 13, 0)],
        stage => panic!("unrecorded competing tips {stage:?}"),
    }
}

async fn query(handle: &node::Handle, request: Request) -> (Reply, Option<Location>) {
    let importer = handle.importer().unwrap();
    let permit = match request {
        Request::Hash(_) => importer.transaction_hash_query(1 << 20),
        Request::Info(_) => importer.transaction_info_query(1 << 20),
        Request::Micro(_) => importer.micro_transaction_query(1 << 20),
        Request::MicroIndex { .. } => unreachable!(),
    }
    .unwrap();
    let ticket = permit
        .submit_located(request, |reply, location| (reply, location))
        .unwrap();
    within(ticket.wait()).await.unwrap()
}

async fn lookup(
    handle: &node::Handle,
    row: &J,
    tx: &SignedTransaction<Transaction>,
    location: Option<Location>,
) {
    let header = block(row).header();
    let (reply, found) = query(handle, Request::Hash(tx.hash())).await;
    assert_eq!(found, location);
    match (location, reply) {
        (None, Reply::MissingTransaction) => (),
        (
            Some(where_found),
            Reply::Transaction {
                transaction,
                header: mined,
            },
        ) => {
            assert_eq!(transaction.encode(), tx.encode());
            assert_eq!(
                mined.as_ref(),
                (where_found != Location::Pool).then_some(&header)
            );
        }
        other => panic!("wrong transaction lookup for {:?}: {other:?}", tx.hash()),
    }

    // Calls must disappear from the public receipt lookup on detachment
    // and come back byte-for-byte on adoption, including named targets.
    let (info, found) = query(handle, Request::Info(tx.hash())).await;
    assert_eq!(found, location);
    match (location, info) {
        (None, Reply::MissingTransaction) | (Some(Location::Pool), Reply::NotMined) => (),
        (Some(Location::Block(_)), Reply::Info { kind, info }) => {
            assert_eq!(kind, tx.transaction().view().kind());
            if let Some(receipt) = row["receipts"].as_array().unwrap().first() {
                let Info::Call(call) = info.unwrap() else {
                    panic!("missing contract call")
                };
                assert_eq!(call.serialize().unwrap(), bytes(&receipt["encoded"]));
                assert_eq!(
                    ae_node::http::transaction::calls::call(&call, Default::default()).unwrap(),
                    receipt["public"]
                );
            } else {
                assert_eq!(info, Err(LookupError::WithoutInfo));
            }
        }
        other => panic!("wrong receipt for {:?}: {other:?}", tx.hash()),
    }

    // The side branch remains addressable by microblock even when the
    // transaction has no public location at all.
    assert_eq!(
        query(handle, Request::Micro(id(row))).await,
        (
            Reply::Transactions {
                transactions: vec![tx.clone()],
                header
            },
            None
        )
    );
}

type Pending = BTreeMap<Hash256, Vec<u8>>;
fn listing(txs: &[Arc<SignedTransaction<Transaction>>]) -> Pending {
    let mut listed = Pending::new();
    for tx in txs {
        assert!(listed.insert(tx.hash(), tx.encode()).is_none());
    }
    listed
}

pub(super) async fn check(handle: &node::Handle, db: &Database, state: &Competition<'_>) {
    let status = db.view().unwrap().status();
    assert_eq!(status.tip, Some(state.tip()));
    let cursor = db.events().cursor();
    let pool = handle
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client;
    // Observe background reconciliation without causing it. peek() and
    // refresh() would repair stale membership before we could detect it.
    let worker = within(async {
        loop {
            let snapshot = pool.inspection().unwrap().await.unwrap();
            if snapshot.chain == status {
                break snapshot;
            }
            assert!(snapshot.chain.revision < status.revision);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    let mut expected = Pending::new();
    let mut owners = BTreeMap::<AccountPublicKey, Pending>::new();
    for (side, counts) in observed(state).into_iter().enumerate() {
        let mut seen = 0;
        for row in state.branches[side][..=state.last[side]].iter().skip(START) {
            let Block::Micro(micro) = block(row) else {
                continue;
            };
            let [tx] = micro.transactions.as_slice() else {
                panic!("one signed input per microblock")
            };
            let owner = tx.transaction().view().origin().unwrap();
            let by_account = owners.entry(owner).or_default();
            let location = if seen < counts.confirmed {
                Some(Location::Block(id(row)))
            } else if seen < counts.confirmed + counts.pending {
                assert!(expected.insert(tx.hash(), tx.encode()).is_none());
                assert!(by_account.insert(tx.hash(), tx.encode()).is_none());
                Some(Location::Pool)
            } else {
                None
            };
            lookup(handle, row, tx, location).await;
            seen += 1;
        }
        assert_eq!(seen, counts.confirmed + counts.pending + counts.stored);
    }
    assert_eq!(worker.active + worker.visited, expected.len());
    let limits = Limits {
        items: 32,
        bytes: 1 << 20,
    };
    let pending = within(pool.pending(limits).unwrap()).await.unwrap();
    assert_eq!(listing(&pending.value), expected);
    drop(pending);
    for (owner, expected) in owners {
        let pending = within(pool.pending_account(owner, limits).unwrap())
            .await
            .unwrap();
        assert_eq!(listing(&pending.value), expected, "owner {owner:?}");
    }
    assert_eq!(db.view().unwrap().status(), status);
    assert_eq!(db.events().cursor(), cursor);
}
