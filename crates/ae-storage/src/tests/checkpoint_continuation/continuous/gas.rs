use super::*;
use ae_chain::gas_prices as prices;
use ae_protocol::Protocol;
use num_bigint::BigInt;

// Roma uses the full declared gas limit. Any attempt to read an execution
// receipt in this calculation would change the pre-Ceres behavior.
#[derive(Clone)]
struct NoReads;
impl ae_trie::NodeReader for NoReads {
    fn node(&self, _: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        panic!("Roma gas observations should not read state leaves")
    }
}

#[derive(Default)]
struct History {
    blocks: HashMap<Hash256, (Block, Roots)>,
    micros: usize,
    transactions: usize,
    used: BigInt,
}
impl prices::Source for History {
    fn header(&mut self, hash: Hash256) -> Result<Option<prices::Header>, prices::Error> {
        Ok(self.blocks.get(&hash).map(|(block, _)| {
            let header = block.header();
            prices::Header {
                previous: Hash256(header.common().previous_hash),
                protocol: header.common().version,
                micro: matches!(block, Block::Micro(_)),
                time: match header {
                    Header::Key(k) => k.time,
                    Header::Micro(m) => m.time,
                },
            }
        }))
    }
    fn stats(&mut self, hash: Hash256, protocol: u32) -> Result<prices::Stats, prices::Error> {
        let (Block::Micro(m), roots) = &self.blocks[&hash] else {
            panic!("key block counted as a gas observation")
        };
        assert_eq!(protocol, m.header.common.version);
        let protocol = Protocol::try_from(protocol).unwrap();
        assert_eq!(protocol, Protocol::Roma);
        let trees = Trees::from_roots_lazy(&roots.state, roots.names, roots.oracles, NoReads);
        let stats = prices::Stats::transactions(
            &m.transactions,
            &m.header.common.height.into(),
            protocol,
            &trees,
            &6_000_000.into(),
            Default::default(),
            || Ok(()),
        )?;
        assert_eq!(stats.total, BigInt::from(6_000_000));
        if m.header.common.height == 7139 {
            // 450,000 base + 280 bytes at 20 + 1,579,000 declared gas.
            assert_eq!(stats.used, BigInt::from(2_034_600));
            assert_eq!(stats.minimum, Some(BigInt::from(1)));
        }
        self.micros += 1;
        self.transactions += m.transactions.len();
        self.used += &stats.used;
        Ok(stats)
    }
}

#[test]
fn roma_recent_gas_uses_real_headers_transactions_and_inclusive_http_windows() {
    let mut history = History::default();
    let mut keys = HashMap::new();
    let mut previous = None;
    // Two contiguous fixtures spanning the 60-minute window at either tip.
    for &(path, digest) in &SEGMENTS[22..=23] {
        let data = checked_json(path, digest);
        for row in data["rows"].as_array().unwrap() {
            let candidate = block(row);
            let hash = hash(&row["hash"]);
            if let Some(parent) = previous {
                assert_eq!(Hash256(candidate.header().common().previous_hash), parent);
            }
            if let Block::Key(k) = &candidate {
                assert!(keys.insert(k.common.height, hash).is_none());
            }
            assert!(
                history
                    .blocks
                    .insert(hash, (candidate, roots(row)))
                    .is_none()
            );
            previous = Some(hash);
        }
    }
    assert_eq!(history.blocks.len(), 61);

    // Key 7140 follows a call at 1544629263067. Advancing by one
    // millisecond excludes it only from the first window.
    for (height, now, steps, totals, expected) in [
        (
            7140,
            1_544_629_323_067i128,
            38,
            (19, 39, 4_366_100),
            [(1, 34), (1, 34), (1, 3), (1, 4)],
        ),
        (
            7140,
            1_544_629_323_068,
            38,
            (19, 39, 4_366_100),
            [(0, 0), (1, 34), (1, 3), (1, 4)],
        ),
        (
            7150,
            1_544_630_855_457,
            45,
            (24, 282, 6_832_740),
            [(0, 0), (2, 12), (2, 12), (1, 5)],
        ),
    ] {
        let mut query = |steps| {
            history.micros = 0;
            history.transactions = 0;
            history.used = BigInt::default();
            prices::recent(
                &mut history,
                keys[&height],
                now,
                prices::Limits {
                    steps,
                    ..Default::default()
                },
                || Ok(()),
            )
        };
        assert!(matches!(
            query(steps - 1),
            Err(prices::Error::ResourceLimit)
        ));
        let result = query(steps).unwrap();
        for ((actual, minutes), (price, utilization)) in
            result.iter().zip([1, 5, 15, 60]).zip(expected)
        {
            assert_eq!(actual.minutes, minutes);
            assert_eq!(actual.minimum, BigInt::from(price));
            assert_eq!(actual.utilization, BigInt::from(utilization));
        }
        assert_eq!(history.micros, totals.0);
        assert_eq!(history.transactions, totals.1);
        assert_eq!(history.used, BigInt::from(totals.2));
    }
}
