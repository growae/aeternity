use super::*;

// Each difference records the client-visible membership bit. A redundant
// record would conceal a mismatch between the two indexes.
fn check_difference(internal: bool, value: &[u8]) -> Result<(), Error> {
    match (internal, value) {
        (false, [1]) | (true, [0]) => Ok(()),
        _ => Err(Error::Corrupt("client chain end")),
    }
}

impl<S: Read> View<S> {
    fn internal_end(&self, hash: Hash256) -> Result<bool, Error> {
        match self.source.get_bounded(&key(ENDS, hash.0), 1)?.as_deref() {
            None => Ok(false),
            Some([]) => Ok(true),
            Some(_) => Err(Error::Corrupt("chain end")),
        }
    }

    // aec_chain_state:internal_insert_transaction marks the new key and
    // unmarks the previous key even when the new branch is not selected.
    pub(super) fn insert_key_ends(
        &self,
        writes: &mut Writes,
        current: Hash256,
        previous: Hash256,
    ) -> Result<(), Error> {
        for (hash, present) in [(current, true), (previous, false)] {
            let marker = key(CLIENT_ENDS, hash.0);
            if let Some(value) = self.source.get_bounded(&marker, 1)? {
                check_difference(self.internal_end(hash)?, &value)?;
                writes.insert(marker, None);
            }
            writes.insert(key(ENDS, hash.0), present.then(Vec::new));
        }
        Ok(())
    }

    // aec_consensus_bitcoin_ng rollback leaves the native end markers alone.
    // Only a change to the internal bit can create or cancel a difference.
    // Each removed key or surviving predecessor is processed exactly once.
    pub(super) fn repair_key_end(
        &self,
        writes: &mut Writes,
        hash: Hash256,
        present: bool,
    ) -> Result<(), Error> {
        let prior = self.internal_end(hash)?;
        if prior != present {
            let marker = key(CLIENT_ENDS, hash.0);
            let update = match self.source.get_bounded(&marker, 1)? {
                Some(value) => {
                    check_difference(prior, &value)?;
                    None
                }
                None => Some(vec![u8::from(prior)]),
            };
            writes.insert(marker, update);
        }
        writes.insert(key(ENDS, hash.0), present.then(Vec::new));
        Ok(())
    }

    /// Complete client-visible marker set in hash order on this snapshot.
    /// A retained marker can refer to a deleted block. Internal consumers
    /// that need the surviving branch ends should use `chain_ends`.
    pub fn client_chain_ends(&self, limit: usize) -> Result<Vec<Hash256>, Error> {
        let internal = self.chain_ends(limit)?;
        if !internal.is_sorted_by(|a, b| a < b) {
            return Err(Error::Corrupt("chain end order"));
        }
        let mut pending = internal.iter().copied().peekable();
        let mut output = Vec::new();
        let mut emit = |hash| {
            if output.len() >= limit {
                return Err(Error::ResourceLimit);
            }
            output.push(hash);
            Ok(())
        };
        let mut previous = None;
        // A difference is either an omitted internal end or an additional
        // client end. Bound both inputs and the merged output separately.
        self.source.visit_range(
            &[CLIENT_ENDS],
            &[CLIENT_ENDS + 1],
            limit.saturating_mul(2),
            &mut |k, v| {
                if k.len() != 33 || k[0] != CLIENT_ENDS {
                    return Err(Error::Corrupt("client chain end"));
                }
                let hash = fixed_hash(&k[1..])?;
                if previous.is_some_and(|p| p >= hash) {
                    return Err(Error::Corrupt("client chain end order"));
                }
                previous = Some(hash);
                while let Some(lower) = pending.next_if(|h| *h < hash) {
                    emit(lower)?;
                }
                let present = pending.next_if_eq(&hash).is_some();
                check_difference(present, v)?;
                if !present {
                    emit(hash)?;
                }
                Ok(())
            },
        )?;
        if previous.is_none() {
            return Ok(internal);
        }
        pending.try_for_each(emit)?;
        Ok(output)
    }
}
