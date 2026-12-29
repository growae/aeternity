// aec_chain_hc:get_micro_blocks_between, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice in repository LICENSE.
use super::{Block, Error, Limits, Read, View, charge};
use ae_types::Hash256;

#[derive(Debug, Clone, Copy)]
pub struct MicroHistoryLimits {
    // Includes the initial key and the predecessor read at the lower boundary.
    pub key_headers: usize,
    pub blocks: Limits,
}

// Return the terminal microblock preceding each covered key, oldest first.
// This is not a concatenation of complete generations. Resolve the canonical
// end once, then follow previous-key links in the caller's immutable snapshot.
pub fn micro_blocks_between<S: Read>(
    view: &View<S>,
    from: u64,
    to: u64,
    mut limits: MicroHistoryLimits,
) -> Result<Vec<Block>, Error> {
    fn header<S: Read>(
        view: &View<S>,
        hash: Hash256,
        remaining: &mut usize,
    ) -> Result<ae_codec::headers::Header, Error> {
        *remaining = remaining.checked_sub(1).ok_or(Error::ResourceLimit)?;
        view.require_header(hash)
    }
    // Native code resolves To even when From > To, and raises if it is absent.
    let hash = view
        .canonical_key(to)?
        .ok_or(Error::MissingCanonicalKey(to))?;
    let mut current = header(view, hash, &mut limits.key_headers)?;
    let mut output = Vec::new();
    while from <= current.common().height {
        let previous_key = Hash256(current.common().previous_key_hash);
        // Preserve the native read order: the previous header must exist even
        // when this generation is empty or supplies the final requested block.
        let previous = header(view, previous_key, &mut limits.key_headers)?;
        let terminal = Hash256(current.common().previous_hash);
        if terminal != previous_key {
            if limits.blocks.items == 0 || limits.blocks.bytes == 0 {
                return Err(Error::ResourceLimit);
            }
            let (block, bytes) = view
                .block_with_size(terminal)?
                .ok_or(Error::Missing(terminal))?;
            charge(bytes, &mut limits.blocks)?;
            output.push(block);
        }
        current = previous;
    }
    output.reverse();
    Ok(output)
}
