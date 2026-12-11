use super::{Error, Rules};
use crate::{admission, block::Block};
use ae_codec::headers::Header;
use ae_hyperchain::{
    chain::{self, Reader, RunEnv},
    signing,
};
use ae_trie::NodeWriter;
use ae_types::{Hash256, Unsigned};
use ae_vm_fate::{maps::MapOrder, value::ObjectPayload};
use num_bigint::BigInt;

#[cfg(test)]
#[path = "validation_tests.rs"]
mod tests;

pub fn score(block: &Block) -> Unsigned {
    match block {
        Block::Key(k) => u64::from(k.target).into(),
        Block::Micro(_) => 0.into(),
    }
}
// Called only for competing forks. Direct extensions are always selected.
pub fn keep_tip(old: &Unsigned, new: &Unsigned, old_height: u64, new_height: u64) -> bool {
    old > new || (old == new && old_height > new_height)
}
pub fn standalone(
    block: &Block,
    parent: Option<&Header>,
    network: &ae_protocol::NetworkProfile,
    rules: &Rules,
) -> Result<(), super::AdmissionError> {
    let h = block.header();
    h.encode().map_err(super::AdmissionError::Encoding)?;
    network
        .validate_version(h.common().height, h.common().version)
        .map_err(super::AdmissionError::Protocol)?;
    if let Block::Key(k) = block {
        signing::verify_key(k).map_err(super::AdmissionError::Seal)?;
    }
    if let (Block::Micro(m), Some(parent)) = (block, parent) {
        let interval = if matches!(parent, Header::Micro(_)) {
            rules.micro_cycle_ms
        } else {
            1
        };
        if u128::from(m.header.time)
            < u128::from(ae_consensus::headers::timestamp(parent)) + u128::from(interval)
        {
            return Err(super::AdmissionError::MicroInterval);
        }
    }
    if u128::from(ae_consensus::headers::timestamp(&h)) >= u128::from(rules.now_ms) + 540_000 {
        return Err(super::AdmissionError::FutureTimestamp);
    }
    if let Block::Micro(m) = block {
        let gas = network.block_gas_limit(&rules.configured_gas_limit);
        admission::validate_body(m, &crate::rewards::number(&gas), rules.body_limits)
            .map_err(super::AdmissionError::Body)?;
    }
    Ok(())
}
pub(super) fn context<E, A, C>(
    block: &Block,
    previous: &Header,
    previous_key: &ae_codec::headers::KeyHeader,
) -> Result<(), Error<E, A, C>> {
    let h = block.header();
    if h.common().previous_hash != previous.hash().map_err(Error::Encoding)?.0 {
        return Err(Error::PreviousHash);
    }
    let key = Header::Key(previous_key.clone())
        .hash()
        .map_err(Error::Encoding)?;
    if h.common().previous_key_hash != key.0 {
        return Err(Error::PreviousKeyHash);
    }
    match previous {
        Header::Key(_) if h.common().previous_hash != key.0 => return Err(Error::PreviousKeyHash),
        Header::Micro(m) if m.common.previous_key_hash != key.0 => {
            return Err(Error::PreviousKeyHash);
        }
        _ => {}
    }
    let expected = previous
        .common()
        .height
        .checked_add(u64::from(matches!(previous, Header::Key(_))))
        .ok_or(Error::Height)?;
    if h.common().height != expected {
        return Err(Error::Height);
    }
    Ok(())
}
pub(super) fn key_target_count<E, A, C>(
    header: &ae_codec::headers::KeyHeader,
    previous_key: &ae_codec::headers::KeyHeader,
) -> Result<(), Error<E, A, C>> {
    if header.end_of_epoch {
        if u64::from(header.target) == header.common.height {
            Ok(())
        } else {
            Err(Error::InvalidEndOfEpoch)
        }
    } else if u64::from(header.target) == u64::from(previous_key.target) + u64::from(!header.hole) {
        Ok(())
    } else {
        Err(Error::WrongTarget)
    }
}
pub(super) fn finalization<
    A: NodeWriter + Clone,
    C: NodeWriter + Clone,
    O: MapOrder,
    S: chain::Source<A, C>,
    E,
>(
    header: &ae_codec::headers::KeyHeader,
    reader: &Reader<A, C, O, S>,
    frame: chain::View<A, C>,
) -> Result<(), Error<E, A, C>> {
    let info = reader
        .finalize_info(&RunEnv::View(std::sync::Arc::new(frame)))
        .map_err(Error::Chain)?;
    match info {
        Some(i)
            if i.fork.as_deref() == Some(header.common.previous_key_hash.as_slice())
                && i.producer == ObjectPayload::Bytes(header.miner.to_vec()) =>
        {
            Ok(())
        }
        _ => Err(Error::InvalidEndOfEpoch),
    }
}
pub(super) fn leader<E, A, C>(
    header: &ae_codec::headers::KeyHeader,
    state: &ae_hyperchain::block::State,
) -> Result<(), Error<E, A, C>> {
    match state.leaders.valid_producer(
        &BigInt::from(header.common.height),
        &ObjectPayload::Bytes(header.miner.to_vec()),
        header.hole,
    ) {
        Ok(true) => Ok(()),
        Ok(false) => Err(Error::InvalidLeader),
        Err(_) => Err(Error::MissingLeader),
    }
}
pub(super) fn root<E, A: NodeWriter, C: NodeWriter>(
    trees: &ae_state::Trees<A, C>,
    header: &Header,
) -> Result<(), Error<E, A, C>> {
    let actual = trees.roots().hash();
    let expected = Hash256(header.common().state_hash);
    if actual == expected {
        Ok(())
    } else {
        Err(Error::StateHash { actual, expected })
    }
}
