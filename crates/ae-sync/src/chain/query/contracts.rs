use super::*;
use ae_chain::contract::{self, Kind, Reader, Reply};

/// Large proof reads walk every store path. Scale the normal execution
/// window with a three-minute ceiling on the extension. Queue admission
/// still uses the ordinary deadline.
pub fn execution_timeout(kind: Kind, normal: std::time::Duration) -> std::time::Duration {
    if kind == Kind::Proof {
        normal
            .saturating_mul(4)
            .min(std::time::Duration::from_secs(180))
            .max(normal)
    } else {
        normal
    }
}

pub struct Permit<'a, O> {
    importer: &'a Importer<O>,
    reservation: blocking::Reservation,
    point_only: bool,
}
impl<O: MapOrder + Send + Sync + 'static> Importer<O> {
    pub fn contract_query(&self, rendering_bytes: usize) -> Result<Permit<'_, O>, Error> {
        self.reserve_contract(rendering_bytes, false)
    }

    // Metadata and code requests never traverse the full contract store.
    // Preserve their admission window even when large proofs are enabled.
    pub fn contract_point_query(&self, rendering_bytes: usize) -> Result<Permit<'_, O>, Error> {
        self.reserve_contract(rendering_bytes, true)
    }

    fn reserve_contract(
        &self,
        rendering_bytes: usize,
        point_only: bool,
    ) -> Result<Permit<'_, O>, Error> {
        self.check_open()?;
        let limits = contract::Limits::default();
        let weight = limits
            .reads
            .read_bytes
            .checked_add(limits.proof.max_work_bytes)
            .and_then(|n| n.checked_add(limits.reads.rlp.max_items.checked_mul(128)?))
            .and_then(|n| n.checked_add(limits.proof.max_entries.checked_mul(128)?))
            .and_then(|n| n.checked_add(rendering_bytes))
            .ok_or(Error::Busy)?;
        if point_only {
            return Ok(Permit {
                importer: self,
                reservation: self.reserve_snapshot(weight)?,
                point_only,
            });
        }
        // The packed proof owns a byte arena, sorted (hash, start, end)
        // index, one decoded node at a time, and bounded RLP output. The
        // work counter also charges repeated visits, not live allocations.
        // The arena and index are dropped before Base64 or JSON rendering.
        let proof = contract::Limits::for_kind(Kind::Proof);
        let generation = proof.proof.max_input_bytes * 2
            + proof.proof.max_entries * (32 + 2 * size_of::<u32>())
            + proof.reads.rlp.max_items * 128;
        let rendering = rendering_bytes
            .checked_add(rendering_bytes.max(proof.proof.max_input_bytes))
            .ok_or(Error::Busy)?;
        let weight = weight.max(generation).max(rendering);
        Ok(Permit {
            importer: self,
            point_only,
            reservation: self.reserve_snapshot(weight)?,
        })
    }
}
impl<O: MapOrder + Send + Sync + 'static> Permit<'_, O> {
    pub fn submit<T: Send + 'static>(
        self,
        key: [u8; 32],
        kind: Kind,
        render: impl FnOnce(Result<Reply, contract::Error>) -> T + Send + 'static,
    ) -> Result<Ticket<T>, Error> {
        self.importer.check_open()?;
        if self.point_only && kind == Kind::Proof {
            return Err(Error::Busy);
        }
        let context = self.importer.context.clone();
        let limits = contract::Limits::for_kind(kind);
        let pending = self.reservation.submit(move |cancel| {
            context.check(&cancel, None)?;
            let view = context.db.view()?;
            let reply = Reader::new(&view, limits).and_then(|reader| {
                reader.query_with_cancel(key, kind, || {
                    cancel.cancelled() || context.stopped.load(std::sync::atomic::Ordering::Acquire)
                })
            });
            drop(view);
            context.check(&cancel, None)?;
            let result = render(reply);
            context.check(&cancel, None)?;
            Ok(result)
        })?;
        Ok(Ticket {
            pending,
            timeout: execution_timeout(kind, self.importer.context.config.timeout),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn only_store_proofs_receive_the_longer_execution_window() {
        let seconds = Duration::from_secs;
        for kind in [Kind::Metadata, Kind::Code] {
            assert_eq!(execution_timeout(kind, seconds(30)), seconds(30));
        }
        for (normal, expected) in [(0, 0), (1, 4), (30, 120), (60, 180), (200, 200)] {
            assert_eq!(
                execution_timeout(Kind::Proof, seconds(normal)),
                seconds(expected)
            );
        }
        assert_eq!(execution_timeout(Kind::Proof, Duration::MAX), Duration::MAX);
    }
}
