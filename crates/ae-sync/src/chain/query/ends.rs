use super::*;

enum EndSet {
    Branches,
    Client,
}

impl<O: MapOrder + Send + Sync + 'static> Importer<O> {
    // Internal callers follow the surviving key branches after rollback.
    pub fn chain_ends<T: Send + 'static>(
        &self,
        limit: usize,
        rendering_bytes: usize,
        render: impl FnOnce(Vec<Hash256>) -> T + Send + 'static,
    ) -> Result<Ticket<T>, Error> {
        self.read_ends(EndSet::Branches, limit, rendering_bytes, render)
    }

    // GetChainEnds exposes the original database markers, including key
    // hashes retained across rollback until later key insertions update them.
    pub fn client_chain_ends<T: Send + 'static>(
        &self,
        limit: usize,
        rendering_bytes: usize,
        render: impl FnOnce(Vec<Hash256>) -> T + Send + 'static,
    ) -> Result<Ticket<T>, Error> {
        self.read_ends(EndSet::Client, limit, rendering_bytes, render)
    }

    fn read_ends<T: Send + 'static>(
        &self,
        selection: EndSet,
        limit: usize,
        rendering_bytes: usize,
        render: impl FnOnce(Vec<Hash256>) -> T + Send + 'static,
    ) -> Result<Ticket<T>, Error> {
        self.check_open()?;
        // The client query merges a second bounded marker range. Rendering
        // and the result stay charged to this job through response delivery.
        let per_end = match selection {
            EndSet::Branches => 128,
            EndSet::Client => 256,
        };
        let weight = limit
            .checked_mul(per_end)
            .and_then(|n| n.checked_add(64 << 10))
            .and_then(|n| n.checked_add(rendering_bytes))
            .ok_or(Error::Busy)?;
        let reservation = match selection {
            EndSet::Branches => self.jobs.reserve(weight)?,
            EndSet::Client => self.reserve_snapshot(weight)?,
        };
        let context = self.context.clone();
        let pending = reservation.submit(move |cancel| {
            context.check(&cancel, None)?;
            let view = context.db.view()?;
            let ends = match selection {
                EndSet::Branches => view.chain_ends(limit),
                EndSet::Client => view.client_chain_ends(limit),
            }
            .map_err(|e| match e {
                repository::Error::ResourceLimit => Error::Busy,
                other => Error::Storage(other),
            })?;
            drop(view);
            context.check(&cancel, None)?;
            let result = render(ends);
            context.check(&cancel, None)?;
            Ok(result)
        })?;
        Ok(Ticket {
            pending,
            timeout: self.context.config.timeout,
        })
    }
}
