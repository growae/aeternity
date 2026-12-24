// Scoped metadata for aehttp_cache_{etag,expires}, aeternity fa2a6d7.
// No response cache and no snapshot/body escapes the joined read job.
use super::*;
use ae_chain::repository::{Read, View, serving};
use ae_mempool::pool::Location;
use ae_storage::pool::Stored;

#[derive(Debug, Clone, Copy)]
pub enum Weight {
    Header,
    Block,
    Generation,
    Transaction,
}

pub trait Reader {
    fn top_block(&mut self) -> Result<Option<Header>, Error>;
    fn top_key_block(&mut self) -> Result<Option<Header>, Error>;
    fn top_header(&mut self) -> Result<Option<Header>, Error>;
    fn header(&mut self, hash: Hash256) -> Result<Option<Header>, Error>;
    fn key_at(&mut self, height: u64) -> Result<Option<Header>, Error>;
    fn generation(&mut self, hash: Hash256) -> Result<Option<Hash256>, Error>;
    // The actual signed record is decoded before returning its location.
    fn transaction(&mut self, hash: Hash256) -> Result<Option<Location>, Error>;
}
enum Source<S: Read> {
    Chain(View<S>),
    Pool(Stored<S>),
}
struct Metadata<S: Read> {
    source: Option<Source<S>>,
    limits: serving::Limits,
}
impl<S: Read> Metadata<S> {
    fn view(&self) -> &View<S> {
        match self.source.as_ref().expect("owned metadata source") {
            Source::Chain(view) => view,
            Source::Pool(pool) => pool.chain(),
        }
    }
}
impl<S: Read> Reader for Metadata<S> {
    fn top_block(&mut self) -> Result<Option<Header>, Error> {
        let view = self.view();
        let Some(hash) = view.status().tip else {
            return Ok(None);
        };
        Ok(view.block(hash)?.map(|block| block.header()))
    }
    fn top_key_block(&mut self) -> Result<Option<Header>, Error> {
        let Some(top) = self.top_block()? else {
            return Ok(None);
        };
        let hash = match top {
            Header::Key(_) => self.view().status().tip.expect("read top"),
            Header::Micro(m) => Hash256(m.common.previous_key_hash),
        };
        Ok(match self.view().block(hash)? {
            Some(Block::Key(key)) => Some(Header::Key(key)),
            _ => None,
        })
    }
    fn top_header(&mut self) -> Result<Option<Header>, Error> {
        let view = self.view();
        match view.status().tip {
            Some(hash) => Ok(view.header(hash)?),
            None => Ok(None),
        }
    }
    fn header(&mut self, hash: Hash256) -> Result<Option<Header>, Error> {
        Ok(self.view().header(hash)?)
    }
    fn key_at(&mut self, height: u64) -> Result<Option<Header>, Error> {
        match self.view().canonical_key(height)? {
            Some(hash) => Ok(self.view().header(hash)?),
            None => Ok(None),
        }
    }
    fn generation(&mut self, hash: Hash256) -> Result<Option<Hash256>, Error> {
        let Some(summary) = serving::generation_summary(self.view(), hash, true, self.limits)?
        else {
            return Ok(None);
        };
        Ok(Some(summary.micros.last().copied().unwrap_or(hash)))
    }
    fn transaction(&mut self, hash: Hash256) -> Result<Option<Location>, Error> {
        if matches!(self.source, Some(Source::Chain(_))) {
            let Some(Source::Chain(view)) = self.source.take() else {
                unreachable!()
            };
            self.source = Some(Source::Pool(Stored::load(view)?));
        }
        let Some(Source::Pool(pool)) = &self.source else {
            unreachable!()
        };
        Ok(pool
            .find_transaction(hash)?
            .map(|(location, _signed)| location))
    }
}

pub struct Permit<'a, O> {
    importer: &'a Importer<O>,
    reservation: blocking::Reservation,
    limits: serving::Limits,
}
impl<O: MapOrder + Send + Sync + 'static> Importer<O> {
    pub fn http_cache_query(&self, class: Weight) -> Result<Permit<'_, O>, Error> {
        self.check_open()?;
        let config = &self.context.config;
        let reads = self.context.db.read_config();
        let limits = serving::Limits {
            items: config.blocks.min(config.messages.items),
            bytes: config.messages.body_bytes.min(config.messages.work_bytes),
        };
        let headers = reads.header_read_weight()?;
        let weight = match class {
            Weight::Header => Some(headers),
            Weight::Block => reads
                .max_block_bytes
                .checked_add(config.messages.work_bytes)
                .and_then(|n| n.checked_add(headers)),
            Weight::Generation => limits
                .items
                .checked_mul(64)
                .and_then(|n| n.checked_add(config.messages.body_bytes))
                .and_then(|n| n.checked_add(config.messages.work_bytes))
                .and_then(|n| n.checked_add(headers)),
            Weight::Transaction => reads
                .max_transaction_record_bytes
                .checked_add(config.messages.work_bytes)
                .and_then(|n| n.checked_add(headers)),
        }
        .ok_or(Error::Busy)?;
        Ok(Permit {
            importer: self,
            // The ETag and expiry callbacks read committed data before the
            // HTTP body. Share its bounded snapshot slot during downloads.
            reservation: self.reserve_snapshot(weight)?,
            limits,
        })
    }
}
impl<O: MapOrder + Send + Sync + 'static> Permit<'_, O> {
    pub fn submit<T: Send + 'static>(
        self,
        evaluate: impl FnOnce(&mut dyn Reader) -> T + Send + 'static,
    ) -> Result<Ticket<T>, Error> {
        self.importer.check_open()?;
        let context = self.importer.context.clone();
        let limits = self.limits;
        let pending = self.reservation.submit(move |cancel| {
            context.check(&cancel, None)?;
            let mut reader = Metadata {
                source: Some(Source::Chain(context.db.view()?)),
                limits,
            };
            let result = evaluate(&mut reader);
            context.check(&cancel, None)?;
            Ok(result)
        })?;
        Ok(Ticket {
            pending,
            timeout: self.importer.context.config.timeout,
        })
    }
}

#[cfg(test)]
mod tests;
