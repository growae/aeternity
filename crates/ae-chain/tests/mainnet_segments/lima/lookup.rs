use super::*;
use ae_chain::{gas_prices as gas, repository as repo};
use ae_state::StateRoots;
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone)]
struct Source(Arc<BTreeMap<Vec<u8>, Vec<u8>>>);

impl ae_trie::NodeReader for Source {
    fn node(&self, _: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        panic!("unmetered trie access")
    }
}
impl repo::Read for Source {
    fn source_id(&self) -> u64 {
        1
    }
    fn get(&self, k: &[u8]) -> Result<Option<Vec<u8>>, repo::Error> {
        Ok(self.0.get(k).cloned())
    }
    fn prefix(&self, _: &[u8], _: usize) -> Result<repo::Entries, repo::Error> {
        panic!("prefix scan")
    }
    fn range(&self, _: &[u8], _: &[u8], _: usize) -> Result<repo::Entries, repo::Error> {
        panic!("range scan")
    }
    fn visit_range(
        &self,
        _: &[u8],
        _: &[u8],
        _: usize,
        _: &mut repo::Visitor<'_>,
    ) -> Result<(), repo::Error> {
        panic!("range scan")
    }
}

struct Receipt {
    index: usize,
    original: Hash256,
    tx: SignedTransaction<Transaction>,
    call: Call,
}
struct Projection {
    view: repo::View<Source>,
    micros: Vec<Hash256>,
    receipts: Vec<Receipt>,
    closing: Hash256,
    previous_generation: Hash256,
}

fn record(calls: &Calls, fees: u64) -> repo::Record {
    repo::Record {
        roots: repo::Roots {
            state: StateRoots {
                calls: calls.root_hash(),
                ..Default::default()
            },
            names: None,
            oracles: None,
        },
        fees: fees.into(),
        fork: Hash256::ZERO,
        fraud: false,
        difficulty: 1.into(),
    }
}

// The public headers commit to six trees. Link separate local query records
// to the calls-only projection. Their hashes are not mainnet block hashes.
fn projection() -> Projection {
    let g = generation();
    let mut rows = BTreeMap::new();
    let leader = Block::Key(key(&g["key"]));
    let mut previous = leader.hash().unwrap();
    rows.insert(
        repo::key(repo::BLOCKS, previous.0),
        leader.encode().unwrap(),
    );
    let mut calls = Calls::default();
    let mut micros = Vec::new();
    let mut receipts = Vec::new();
    for (index, row) in g["rows"].as_array().unwrap().iter().enumerate() {
        let Header::Micro(m) = header(&row["header"]) else {
            panic!()
        };
        let steps = row["steps"].as_array().unwrap();
        let mut block = body(&m, steps);
        for (tx, step) in block.transactions.iter().zip(steps) {
            rows.insert(repo::key(repo::TRANSACTIONS, tx.hash().0), tx.encode());
            if let Some(raw) = step.get("call") {
                let id = bytes(&raw["id"]).try_into().unwrap();
                let call = Call::deserialize(id, &bytes(&raw["encoded"])).unwrap();
                calls.insert(&call).unwrap();
                assert_eq!(
                    hex::encode(calls.root_hash().unwrap().0),
                    CALL_ROOTS[receipts.len()]
                );
                receipts.push(Receipt {
                    index,
                    original: Header::Micro(m.clone()).hash().unwrap(),
                    tx: tx.clone(),
                    call,
                });
            }
        }
        let r = record(&calls, row["fees"].as_u64().unwrap());
        let root = r.roots.state.hash().0;
        assert_ne!(root, m.common.state_hash);
        if let Some(receipt) = receipts.last().filter(|r| r.index == index) {
            // Both readers must reject this deliberately mismatched pair.
            rows.insert(
                repo::key(repo::BLOCKS, receipt.original.0),
                Block::Micro(block.clone()).encode().unwrap(),
            );
            rows.insert(repo::key(repo::RECORDS, receipt.original.0), r.encode());
        }
        block.header.common.previous_hash = previous.0;
        block.header.common.state_hash = root;
        block.header.signature = [0; 64];
        let block = Block::Micro(block);
        previous = block.hash().unwrap();
        rows.insert(repo::key(repo::BLOCKS, previous.0), block.encode().unwrap());
        rows.insert(repo::key(repo::RECORDS, previous.0), r.encode());
        micros.push(previous);
    }
    assert_eq!((micros.len(), receipts.len()), (356, 8));
    for (h, node) in calls.tree().store().nodes() {
        rows.insert(repo::key(repo::NODES, h.0), node.clone());
    }
    calls.prune();
    let r = record(&calls, 12_017_168_000_000_000);
    let mut next = key(&g["next_key"]);
    next.common.state_hash = r.roots.state.hash().0;
    next.common.previous_hash = previous.0;
    next.seal = [0; 42];
    let next = Block::Key(next);
    let closing = next.hash().unwrap();
    rows.insert(repo::key(repo::BLOCKS, closing.0), next.encode().unwrap());
    rows.insert(repo::key(repo::RECORDS, closing.0), r.encode());
    rows.insert(
        repo::IDENTITY.to_vec(),
        repo::Identity::new(
            &NetworkProfile::mainnet(),
            ae_protocol::MAINNET_GENESIS_HASH,
            Hash256::ZERO,
        )
        .encode(),
    );
    rows.insert(
        repo::STATUS.to_vec(),
        repo::Status {
            revision: 1,
            tip: Some(closing),
        }
        .encode(),
    );
    let view = repo::View::load(Source(Arc::new(rows))).unwrap();
    Projection {
        view,
        micros,
        receipts,
        closing,
        previous_generation: Hash256(leader.header().common().previous_hash),
    }
}

#[test]
fn historical_calls_remain_addressable_after_the_projected_key_prunes_calls() {
    let p = projection();
    // Two view reads, three per request, 79 root opens and 333 trie reads.
    let budget = 2 + 96 * 3 + 79 + 333;
    for reads in [budget, budget - 1] {
        let limits = info::repository::Limits {
            reads,
            ..Default::default()
        };
        let mut reader = info::repository::Reader::new(&p.view, limits).unwrap();
        for (index, receipt) in p.receipts.iter().enumerate() {
            let mut lookup = |h| info::select(&receipt.tx, h, &mut reader, Default::default());
            let found = Ok(info::Info::Call(Box::new(receipt.call.clone())));
            let absent = Err(info::Error::CallNotFound);
            assert_eq!(
                lookup(receipt.original),
                Err(info::Error::Backend(repo::Error::Corrupt(
                    "call state binding"
                )))
            );
            assert_eq!(lookup(p.micros[receipt.index - 1]), absent);
            for at in &p.receipts {
                let expected = if at.index < receipt.index {
                    &absent
                } else {
                    &found
                };
                assert_eq!(&lookup(p.micros[at.index]), expected);
            }
            assert_eq!(lookup(*p.micros.last().unwrap()), found);
            if reads < budget && index + 1 == p.receipts.len() {
                assert_eq!(
                    lookup(p.closing),
                    Err(info::Error::Backend(repo::Error::ResourceLimit))
                );
            } else {
                assert_eq!(lookup(p.closing), absent);
            }
        }
    }
}

#[test]
fn projected_gas_windows_include_the_cutoff_and_share_a_bounded_cursor() {
    let p = projection();
    // Anchor a historical query exactly one minute after the last call.
    let hash = p.micros[304];
    let now = 1_573_065_735_831i128 + 60_000;
    let reader = |reads| {
        let mut limits = gas::repository::ReadLimits::default();
        limits.reads.reads = reads;
        gas::repository::Reader::new(&p.view, 6_000_000.into(), limits).unwrap()
    };
    let summarize = |reads, steps| {
        gas::summarize_windows(
            &mut reader(reads),
            hash,
            now,
            &[1, 2, 5, 15],
            gas::Limits {
                steps,
                ..Default::default()
            },
            || Ok(()),
        )
    };
    // 276 micros, four cutoff probes, two view reads, 276 triples
    // (body, state, retention), 344 transaction pairs and 211 calls roots.
    let steps = 276 + 4;
    let reads = 2 + steps + 276 * 3 + 344 * 2 + 211;
    let windows = summarize(reads, steps).unwrap();
    assert_eq!(windows.len(), 4);
    for (w, (minutes, utilization)) in windows.iter().zip([(1, 30), (2, 3), (5, 2), (15, 1)]) {
        assert_eq!(w.minutes, minutes);
        assert_eq!(w.minimum, BigInt::from(1_000_000_000u64));
        assert_eq!(w.utilization, BigInt::from(utilization));
    }
    assert!(matches!(
        summarize(reads - 1, steps),
        Err(gas::Error::ResourceLimit)
    ));
    assert!(matches!(
        summarize(reads, steps - 1),
        Err(gas::Error::ResourceLimit)
    ));
    // Moving the one-minute cutoff one millisecond past the last call
    // excludes the starting microblock after a single header probe.
    let outside = gas::summarize_windows(
        &mut reader(3),
        hash,
        now + 1,
        &[1],
        gas::Limits {
            steps: 1,
            ..Default::default()
        },
        || Ok(()),
    )
    .unwrap();
    assert_eq!(outside.len(), 1);
    assert_eq!(outside[0].minimum, BigInt::from(0));
    assert_eq!(outside[0].utilization, BigInt::from(0));

    let source = reader(4096);
    assert_eq!(
        source.uncached_stats(hash, 4, || Ok(())).unwrap().used,
        BigInt::from(1_799_680)
    );
    for r in &p.receipts {
        assert!(matches!(
            source.uncached_stats(r.original, 4, || Ok(())),
            Err(gas::Error::Backend(repo::Error::Corrupt(
                "gas observation state binding"
            )))
        ));
    }
    // Earlier generations are intentionally absent. A longer query must not
    // present a partial result as a complete 60-minute window.
    assert!(matches!(
        gas::recent(&mut reader(2234), hash, now, Default::default(), || Ok(())),
        Err(gas::Error::MissingHeader(missing)) if missing == p.previous_generation
    ));
    assert!(matches!(
        gas::recent(&mut reader(2233), hash, now, Default::default(), || Ok(())),
        Err(gas::Error::ResourceLimit)
    ));
}
