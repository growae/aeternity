// aec_consensus_hc:beneficiary/get_slot_info, aeternity fa2a6d7. ISC: LICENSE.
use super::{conductor::runtime::clock, eoe, scoped};
use crate::chain;
use ae_chain::repository as repo;
use ae_hyperchain::{chain::RunEnv, producer};
use ae_types::{AccountPublicKey, Hash256};
use ae_vm_fate::{maps::MapOrder, value::Value};
use num_bigint::BigInt;
use std::sync::{Arc, Weak};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Closed,
    Busy,
    Source(chain::Error),
    Clock(super::conductor::Error),
    State(&'static str),
    NotInCache,
}
struct Bound<O> {
    source: Weak<eoe::Source>,
    execution: repo::HyperchainConfig<O>,
    producer: scoped::Producer<O>,
    block_time: BigInt,
}
pub struct Client<O>(Arc<Bound<O>>);
impl<O> Clone for Client<O> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
impl<O: MapOrder + Clone + Send + Sync + 'static> Client<O> {
    pub(super) fn new(
        source: &Arc<eoe::Source>,
        execution: repo::HyperchainConfig<O>,
        producer: scoped::Producer<O>,
        block_time: BigInt,
    ) -> Self {
        Self(Arc::new(Bound {
            source: Arc::downgrade(source),
            execution,
            producer,
            block_time,
        }))
    }
    pub fn check(&self) -> Result<(), Error> {
        self.0.producer.check().map_err(Error::Source)?;
        self.0.source.upgrade().ok_or(Error::Closed)?;
        Ok(())
    }
    fn previous_epoch(
        &self,
        source: &eoe::Source,
    ) -> Result<ae_hyperchain::chain::EpochInfo, Error> {
        let captured = source
            .snapshots()
            .view()
            .map_err(|_| Error::State("selected snapshot"))?;
        let view = captured.value;
        let tip = view.status().tip.ok_or(Error::State("selected tip"))?;
        let top = view
            .require_header(tip)
            .map_err(|_| Error::State("selected header"))?;
        let previous = Hash256(top.common().previous_hash);
        let header = view
            .require_header(previous)
            .map_err(|_| Error::State("previous header"))?;
        let execution = &self.0.execution;
        let mut profile = execution.profile.as_ref().clone();
        profile.network = view
            .protocol_profile(
                &profile.network,
                header.common().height,
                execution.limits.history,
            )
            .map_err(|_| Error::State("previous protocol"))?;
        let reader = execution
            .reader(view.clone(), Arc::new(profile))
            .map_err(|_| Error::State("previous reader"))?;
        let run = reader
            .view(&RunEnv::Hash(previous.0.to_vec()))
            .map_err(|_| Error::State("previous state"))?;
        let info = reader
            .epoch_info(&RunEnv::View(run))
            .map_err(|_| Error::State("previous epoch"))?;
        Ok(info)
    }
    // Bounded blocking executor only. This reads the accepted top's previous
    // state, not the next production candidate or the current epoch state.
    // The existing schedule is consulted once; this never computes/fills it.
    pub fn read(&self, clock: &clock::Client) -> Result<AccountPublicKey, Error> {
        self.check()?;
        clock.check().map_err(Error::Clock)?;
        let source = self.0.source.upgrade().ok_or(Error::Closed)?;
        let info = self.previous_epoch(&source)?;
        if self.0.block_time.bits() > 32768 || info.first.bits() > 32768 {
            return Err(Error::Busy);
        }
        let now = clock.now().map_err(Error::Clock)?;
        let start: BigInt = if info.epoch == Value::Integer(1.into()) {
            1.into()
        } else {
            &info.first - 1
        };
        let height: u64 = start
            .try_into()
            .map_err(|_| Error::State("epoch start height"))?;
        // Native get_t0 reads the current canonical key after clock sampling.
        // Release the epoch snapshot first; do not reuse its earlier index if
        // a reorganization occurred during contract execution or clock I/O.
        let current = source
            .snapshots()
            .view()
            .map_err(|_| Error::State("epoch start snapshot"))?;
        let view = current.value;
        let key = view
            .canonical_key(height)
            .map_err(|_| Error::State("epoch start key"))?
            .ok_or(Error::State("missing epoch start key"))?;
        let header = view
            .require_header(key)
            .map_err(|_| Error::State("epoch start header"))?;
        let ae_codec::headers::Header::Key(header) = header else {
            return Err(Error::State("epoch start header type"));
        };
        let slot = producer::epoch_slot(
            info,
            &BigInt::from(now),
            header.time.into(),
            &self.0.block_time,
        )
        .ok_or(Error::State("zero block time"))?;
        let result = self
            .0
            .producer
            .cached_leader(&slot.slot)
            .map_err(Error::Source)?;
        self.check()?;
        clock.check().map_err(Error::Clock)?;
        result.ok_or(Error::NotInCache)
    }
}
