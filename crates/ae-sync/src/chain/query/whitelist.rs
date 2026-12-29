// Canonical key selection for apps/aeutils/priv/create_whitelist at fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{Error, Hash256, Importer, MapOrder, Ticket, repository};
use ae_protocol::ConsensusAlgorithm;

// The loader's 100,000-node JSON budget includes the root object.
pub const MAX_ENTRIES: usize = 99_999;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Request {
    pub start: i128,
    pub count: i128,
    pub step: i128,
}

impl Default for Request {
    fn default() -> Self {
        Self {
            start: 100,
            count: 1000,
            step: 1,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Report {
    StartTooLow,
    TooManyEntries,
    Hashes(Vec<(u64, Hash256)>),
}

impl Request {
    pub fn entry_bound(self) -> usize {
        // The original maps:from_list collapses repeated heights at step zero.
        let limit = if self.step == 0 { 1 } else { MAX_ENTRIES };
        self.count.clamp(0, limit as i128) as usize
    }

    fn select(
        self,
        top: u64,
        algorithm: ConsensusAlgorithm,
        mut lookup: impl FnMut(u64) -> Result<Option<Hash256>, Error>,
    ) -> Result<Report, Error> {
        // Saturation can only produce a height outside the u64 chain.
        let top = i128::from(top);
        let mut height = top.saturating_sub(self.start);
        if height <= 0 {
            return Ok(Report::StartTooLow);
        }
        if height > top || self.count <= 0 {
            return Ok(Report::Hashes(Vec::new()));
        }
        let capacity = self
            .entry_bound()
            .min(usize::try_from(top).unwrap_or(usize::MAX));
        let mut hashes = Vec::with_capacity(capacity);
        while height > 0 && height <= top && (hashes.len() as i128) < self.count {
            let current = height as u64;
            let Some(hash) = lookup(current)? else {
                // aec_chain_state:get_key_block_hash_at_height/2 uses the
                // consensus of the selected top to distinguish an HC gap.
                if algorithm == ConsensusAlgorithm::Hyperchain {
                    break;
                }
                return Err(repository::Error::MissingCanonicalKey(current).into());
            };
            // An extra successful lookup proves the result would overflow.
            // A count above the limit can still stop at genesis or an HC gap.
            if hashes.len() == MAX_ENTRIES {
                return Ok(Report::TooManyEntries);
            }
            hashes.push((current, hash));
            if self.step == 0 {
                break;
            }
            height = height.saturating_sub(self.step);
        }
        Ok(Report::Hashes(hashes))
    }
}

impl<O: MapOrder + Send + Sync + 'static> Importer<O> {
    pub fn whitelist<T: Send + 'static>(
        &self,
        request: Request,
        rendering_bytes: usize,
        render: impl FnOnce(Report) -> T + Send + 'static,
    ) -> Result<Ticket<T>, Error> {
        self.check_open()?;
        let weight = self
            .context
            .db
            .read_config()
            .header_read_weight()?
            .checked_add(request.entry_bound() * size_of::<(u64, Hash256)>())
            .and_then(|n| n.checked_add(rendering_bytes))
            .ok_or(Error::Busy)?;
        let reservation = self.reserve_diagnostic(weight)?;
        let context = self.context.clone();
        let pending = reservation.submit(move |cancel| {
            context.check(&cancel, None)?;
            let view = context.db.view()?;
            let tip = view.status().tip.ok_or(repository::Error::Uninitialized)?;
            let top = view.require_header(tip)?.common().height;
            let report = request.select(top, view.identity().algorithm_at(top), |height| {
                if cancel.cancelled() {
                    return Err(Error::Cancelled);
                }
                Ok(view.canonical_key(height)?)
            })?;
            drop(view);
            context.check(&cancel, None)?;
            let result = render(report);
            context.check(&cancel, None)?;
            Ok(result)
        })?;
        Ok(Ticket {
            pending,
            timeout: self.context.config.timeout,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ConsensusAlgorithm::{Cuckoo, Hyperchain, OnDemand};

    fn hash(height: u64) -> Hash256 {
        let mut bytes = [0; 32];
        bytes[..8].copy_from_slice(&height.to_be_bytes());
        Hash256(bytes)
    }

    fn selected(top: u64, start: i128, count: i128, step: i128, expected: &[u64]) {
        let mut reads = Vec::new();
        let report = Request { start, count, step }
            .select(top, Cuckoo, |height| {
                reads.push(height);
                Ok(Some(hash(height)))
            })
            .unwrap();
        assert_eq!(reads, expected);
        assert_eq!(
            report,
            Report::Hashes(expected.iter().map(|&h| (h, hash(h))).collect())
        );
    }

    #[test]
    fn signed_ranges_stop_at_tip_and_before_genesis_without_wrapping() {
        assert_eq!(
            Request::default()
                .select(103, Cuckoo, |h| Ok(Some(hash(h))))
                .unwrap(),
            Report::Hashes(vec![(3, hash(3)), (2, hash(2)), (1, hash(1))])
        );
        selected(12, 1, 3, 2, &[11, 9, 7]);
        selected(12, 4, i128::MAX, 3, &[8, 5, 2]);
        selected(12, 5, i128::MAX, -2, &[7, 9, 11]);
        selected(12, 0, i128::MAX, 0, &[12]);
        selected(12, 0, -1, 1, &[]);
        selected(12, 0, 0, 1, &[]);
        selected(12, -1, 1, 1, &[]);
        selected(u64::MAX, i128::MIN, 1, 1, &[]);
        selected(u64::MAX, 0, i128::MAX, i128::MIN, &[u64::MAX]);
        selected(u64::MAX, 0, i128::MAX, i128::MAX, &[u64::MAX]);
        selected(
            u64::MAX,
            0,
            i128::MAX,
            i128::from(i64::MAX),
            &[u64::MAX, 1 << 63, 1],
        );
        for (top, start) in [(0, 0), (5, 5), (5, 6)] {
            let request = Request {
                start,
                count: 0,
                step: 1,
            };
            assert_eq!(
                request.select(top, Cuckoo, |_| panic!("invalid start must precede reads")),
                Ok(Report::StartTooLow)
            );
        }
    }

    #[test]
    fn only_a_hyperchain_gap_returns_the_collected_prefix() {
        let request = Request {
            start: 0,
            count: 1000,
            step: 1,
        };
        for missing in [2, 3, 4] {
            let gap = |height| {
                assert!(height >= missing, "read past the gap");
                Ok((height != missing).then(|| hash(height)))
            };
            let prefix = (missing + 1..=4).rev().map(|h| (h, hash(h))).collect();
            assert_eq!(
                request.select(4, Hyperchain, gap),
                Ok(Report::Hashes(prefix))
            );
            for algorithm in [Cuckoo, OnDemand] {
                assert_eq!(
                    request.select(4, algorithm, gap),
                    Err(Error::Storage(repository::Error::MissingCanonicalKey(
                        missing
                    )))
                );
            }
        }
        for error in [Error::Cancelled, Error::RecoveryRequired] {
            let result = request.select(4, Hyperchain, |height| match height {
                4 => Ok(Some(hash(4))),
                3 => Err(error.clone()),
                _ => panic!("continued past an interrupted read"),
            });
            assert_eq!(result, Err(error));
        }
    }

    #[test]
    fn limit_applies_to_actual_unique_entries_instead_of_requested_count() {
        let request = Request {
            start: 0,
            count: i128::MAX,
            step: 1,
        };
        let limit = MAX_ENTRIES as u64;
        let full = |height| Ok(Some(hash(height)));
        let Report::Hashes(keys) = request.select(limit, Cuckoo, full).unwrap() else {
            panic!("exactly at limit");
        };
        assert_eq!(keys.len(), MAX_ENTRIES);
        assert_eq!(keys.last(), Some(&(1, hash(1))));
        let gap = |height| Ok((height != 1).then(|| hash(height)));
        assert!(matches!(
            request.select(limit + 1, Hyperchain, gap),
            Ok(Report::Hashes(keys)) if keys.len() == MAX_ENTRIES
        ));
        assert_eq!(
            request.select(limit + 1, Cuckoo, full),
            Ok(Report::TooManyEntries)
        );
    }
}
