// aec_block_insertion:build_insertion_ctx/get_n_key_nodes_from, fa2a6d7.
// Copyright (c) 2020, Aeternity Anstalt. ISC: repository LICENSE.
use crate::headers;
use ae_codec::headers::{Header, KeyHeader};
use ae_protocol::ConsensusAlgorithm;
use ae_types::Hash256;

#[derive(Debug)]
pub enum Error<E> {
    Read(E),
    Linkage(headers::Error),
    InvalidStoredKey(Hash256),
    ResourceLimit,
}

#[derive(Debug)]
pub struct Context {
    pub previous: Header,
    pub previous_key: KeyHeader,
    // Full key headers, oldest first. Consensus-specific trimming is not
    // needed for an immutable snapshot; callers can borrow the whole window.
    pub recent_keys: Vec<KeyHeader>,
}
impl Context {
    pub fn headers(&self) -> headers::Context<'_> {
        headers::Context {
            previous: &self.previous,
            previous_key: &self.previous_key,
            recent_keys: &self.recent_keys,
        }
    }
}

// Read must resolve authenticated headers from one immutable chain view.
// Missing headers and storage errors remain distinct from linkage rejection.
// In particular, resolve the declared key before deriving any parent context.
pub fn build<E>(
    incoming: &Header,
    algorithm: ConsensusAlgorithm,
    maximum_recent_keys: usize,
    mut read: impl FnMut(Hash256) -> Result<Header, E>,
) -> Result<Context, Error<E>> {
    let common = incoming.common();
    let key_hash = Hash256(common.previous_key_hash);
    let Header::Key(previous_key) = read(key_hash).map_err(Error::Read)? else {
        return Err(Error::InvalidStoredKey(key_hash));
    };
    let previous = if common.previous_hash == common.previous_key_hash {
        Header::Key(previous_key.clone())
    } else {
        let previous = read(Hash256(common.previous_hash)).map_err(Error::Read)?;
        match &previous {
            Header::Key(_) => return Err(Error::Linkage(headers::Error::PreviousKeyHash)),
            Header::Micro(m) if m.common.previous_key_hash != common.previous_key_hash => {
                return Err(Error::Linkage(headers::Error::PreviousKeyHash));
            }
            _ => previous,
        }
    };
    let increment = if algorithm == ConsensusAlgorithm::Hyperchain {
        matches!(previous, Header::Key(_))
    } else {
        matches!(incoming, Header::Key(_))
    };
    let expected_height = previous
        .common()
        .height
        .checked_add(u64::from(increment))
        .ok_or(Error::Linkage(headers::Error::Height))?;
    if common.height != expected_height {
        return Err(Error::Linkage(headers::Error::Height));
    }
    let window = match incoming {
        Header::Micro(_) => 0,
        Header::Key(_) => common
            .height
            .min(if algorithm == ConsensusAlgorithm::Cuckoo {
                18
            } else {
                1
            }) as usize,
    };
    if window > maximum_recent_keys {
        return Err(Error::ResourceLimit);
    }
    let mut recent_keys = Vec::with_capacity(window);
    if window != 0 {
        let mut key = previous_key.clone();
        for i in 0..window {
            let next = Hash256(key.common.previous_key_hash);
            recent_keys.push(key);
            if i + 1 == window {
                break;
            }
            let Header::Key(k) = read(next).map_err(Error::Read)? else {
                return Err(Error::InvalidStoredKey(next));
            };
            key = k;
        }
        recent_keys.reverse();
    }
    Ok(Context {
        previous,
        previous_key,
        recent_keys,
    })
}
