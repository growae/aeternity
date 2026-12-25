// Check the configured worker and the same snapshot queries used by clients.
// The two competing histories share the key at height 200.
use super::*;
use ae_chain::transaction_info::{Error as LookupError, Info};
use ae_mempool::pool::accounts::Limits;
use ae_sync::chain::query::transactions::{Reply, Request};
use std::collections::BTreeMap;

// Original find_tx_with_location samples in arrival order, maps first then
// naming first. Each pair gives the two last imported rows and the locations
// in signed transaction order on each branch. C is confirmed in its own
// microblock, P is pending and S is stored only. Both recorded pool reads
// (before and after top_change) contain exactly the P entries.
type Sample = ([usize; 2], [&'static str; 2]);
const SAMPLES: [[Sample; 28]; 2] = [
    [
        ([250, 249], ["C", ""]),
        ([251, 249], ["CC", ""]),
        ([252, 249], ["CCC", ""]),
        ([253, 249], ["CCCC", ""]),
        ([254, 249], ["CCCCC", ""]),
        ([255, 249], ["CCCCC", ""]),
        ([255, 250], ["CCCCC", "S"]),
        ([255, 251], ["CCCCC", "SS"]),
        ([255, 252], ["CCCCC", "SS"]),
        ([255, 253], ["CCCCC", "SSS"]),
        ([255, 254], ["CCCCC", "SSSS"]),
        ([255, 255], ["CCCCC", "SSSSS"]),
        ([255, 256], ["CCCCC", "SSSSSS"]),
        ([255, 257], ["CCCCC", "SSSSSSS"]),
        ([255, 258], ["CCCCC", "SSSSSSSS"]),
        ([255, 259], ["CCCCC", "SSSSSSSSS"]),
        ([255, 260], ["CCCCC", "SSSSSSSSSS"]),
        ([255, 261], ["CCCCC", "SSSSSSSSSSS"]),
        ([255, 262], ["CCCCC", "SSSSSSSSSSSS"]),
        ([255, 263], ["PPPPP", "CCCCCCCCCCCC"]),
        ([256, 263], ["PPPPP", "CCCCCCCCCCCC"]),
        ([257, 263], ["PPPPPS", "CCCCCCCCCCCC"]),
        ([258, 263], ["CCCCCC", "PPPPPPPPPPPP"]),
        ([258, 264], ["CCCCCC", "PPPPPPPPPPPPS"]),
        ([258, 265], ["CCCCCC", "PPPPPPPPPPPPS"]),
        ([259, 265], ["CCCCCC", "PPPPPPPPPPPPS"]),
        ([260, 265], ["CCCCCC", "PPPPPPPPPPPPS"]),
        ([438, 265], ["CCCCCC", "PPPPPPPPPPPPS"]),
    ],
    [
        ([249, 250], ["", "C"]),
        ([249, 251], ["", "CC"]),
        ([249, 252], ["", "CC"]),
        ([250, 252], ["S", "CC"]),
        ([251, 252], ["SS", "CC"]),
        ([252, 252], ["SSS", "CC"]),
        ([253, 252], ["SSSS", "CC"]),
        ([254, 252], ["SSSSS", "CC"]),
        ([255, 252], ["SSSSS", "CC"]),
        ([256, 252], ["CCCCC", "PP"]),
        ([256, 253], ["CCCCC", "PPS"]),
        ([256, 254], ["CCCCC", "PPSS"]),
        ([256, 255], ["CCCCC", "PPSSS"]),
        ([256, 256], ["CCCCC", "PPSSSS"]),
        ([256, 257], ["CCCCC", "PPSSSSS"]),
        ([256, 258], ["CCCCC", "PPSSSSSS"]),
        ([256, 259], ["CCCCC", "PPSSSSSSS"]),
        ([256, 260], ["CCCCC", "PPSSSSSSSS"]),
        ([256, 261], ["CCCCC", "PPSSSSSSSSS"]),
        ([256, 262], ["CCCCC", "PPSSSSSSSSSS"]),
        ([256, 263], ["CCCCC", "PPSSSSSSSSSS"]),
        ([256, 264], ["CCCCC", "PPSSSSSSSSSSS"]),
        ([256, 265], ["PPPPP", "CCCCCCCCCCCCC"]),
        ([257, 265], ["PPPPPS", "CCCCCCCCCCCCC"]),
        ([258, 265], ["PPPPPS", "CCCCCCCCCCCCC"]),
        ([259, 265], ["CCCCCC", "PPPPPPPPPPPPP"]),
        ([260, 265], ["CCCCCC", "PPPPPPPPPPPPP"]),
        ([438, 265], ["CCCCCC", "PPPPPPPPPPPPP"]),
    ],
];

fn observed(state: &Competition<'_>) -> [&'static str; 2] {
    let step = state.last[MAPS] + state.last[NAMES] - 2 * CUT;
    let sample = match step {
        0 => return ["", ""],
        1..=27 => step - 1,
        205 => 27,
        _ => panic!("no competing transaction capture at step {step}"),
    };
    let (last, locations) = SAMPLES[state.first][sample];
    assert_eq!(state.last, last, "competing transaction sample {step}");
    locations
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
    let revision = state.last[MAPS] + state.last[NAMES] - CUT + 1;
    assert_eq!(status.revision, revision as u64);
    let cursor = db.events().cursor();
    let committed = db.pool_view().unwrap();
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
    for (side, locations) in observed(state).into_iter().enumerate() {
        let mut captured = locations.bytes();
        for row in state.branches[side][..=state.last[side]].iter().skip(START) {
            let Block::Micro(micro) = block(row) else {
                continue;
            };
            let [tx] = micro.transactions.as_slice() else {
                panic!("one signed input per microblock")
            };
            let owner = tx.transaction().view().origin().unwrap();
            let by_account = owners.entry(owner).or_default();
            let location = match captured.next() {
                Some(b'C') => Some(Location::Block(id(row))),
                Some(b'P') => {
                    assert!(expected.insert(tx.hash(), tx.encode()).is_none());
                    assert!(by_account.insert(tx.hash(), tx.encode()).is_none());
                    Some(Location::Pool)
                }
                Some(b'S') => None,
                other => panic!("missing or invalid location {other:?} for {:?}", tx.hash()),
            };
            let durable = location.unwrap_or(Location::Deleted);
            assert_eq!(committed.location(tx.hash()).unwrap(), durable);
            assert_eq!(committed.client_location(tx.hash()).unwrap(), durable);
            lookup(handle, row, tx, location).await;
        }
        assert_eq!(captured.next(), None, "unused locations on branch {side}");
    }
    assert_eq!(
        committed.members(32).unwrap(),
        expected.keys().copied().collect::<Vec<_>>()
    );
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
