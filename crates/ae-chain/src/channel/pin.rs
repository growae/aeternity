// aesc_fsm:check_block_hash, aeternity fa2a6d7.
// Copyright (c) 2018, Aeternity Anstalt. ISC: repository LICENSE.
use crate::repository::{self as repo, Read, View};
use ae_types::{Hash256, Unsigned};
use num_bigint::{BigInt, Sign};

#[derive(Debug, Clone)]
pub struct Bounds {
    pub not_newer_than: Unsigned,
    pub not_older_than: Unsigned,
}
#[derive(Debug)]
pub enum Error {
    MalformedHash,
    UnknownHash,
    TooNew,
    TooOld,
    InFork,
    Repository(repo::Error),
}
impl Error {
    pub fn is_operational(&self) -> bool {
        matches!(self, Self::Repository(_))
    }
}
// The caller supplies its already-metered authentication snapshot. Preserve
// ordering: zero sentinel; header presence; range; canonical membership. A
// retained header may be valid even when its old state trees were pruned.
pub(crate) fn check<S: Read>(
    view: &View<S>,
    current_height: u64,
    hash: &[u8],
    bounds: &Bounds,
) -> Result<(), Error> {
    let hash = Hash256(hash.try_into().map_err(|_| Error::MalformedHash)?);
    if hash == Hash256::ZERO {
        return Ok(());
    }
    let header = view
        .header(hash)
        .map_err(Error::Repository)?
        .ok_or(Error::UnknownHash)?;
    let height = BigInt::from(header.common().height);
    let current = BigInt::from(current_height);
    let newer = BigInt::from_bytes_be(Sign::Plus, bounds.not_newer_than.as_bytes());
    let older = BigInt::from_bytes_be(Sign::Plus, bounds.not_older_than.as_bytes());
    if height > &current - newer {
        return Err(Error::TooNew);
    }
    if height < current - older {
        return Err(Error::TooOld);
    }
    if !view.is_canonical(hash).map_err(Error::Repository)? {
        return Err(Error::InFork);
    }
    Ok(())
}
