use super::*;

// Magnitude storage rounded to whole limbs, without materializing bytes.
// Struct/map overhead is separate from this dynamic integer budget.
pub fn integer_bytes(value: &BigInt) -> usize {
    usize::try_from(value.bits().div_ceil(64))
        .ok()
        .and_then(|n| n.checked_mul(8))
        .unwrap_or(usize::MAX)
}

impl Pool {
    pub fn retained_expiry_bytes(&self) -> usize {
        self.expiry_bytes
    }
    pub(super) fn check_expiry(&self, value: &BigInt) -> Result<(), Error> {
        if integer_bytes(value) > self.limits.expiry_bytes {
            Err(Error::ResourceLimit)
        } else {
            Ok(())
        }
    }
    pub(super) fn add_expiry(&self, height: u64, residency: &BigInt) -> Result<BigInt, Error> {
        self.check_expiry(residency)?;
        let value = residency + height;
        self.check_expiry(&value)?;
        Ok(value)
    }
    pub(super) fn expiry(&self, tx: &Signed, residency: &BigInt) -> Result<BigInt, Error> {
        let mut expiry = self.add_expiry(self.gc_height, residency)?;
        if let Some(ttl) = tx.transaction().view().ttl() {
            // Transaction TTLs are unsigned and already bounded by record decoding.
            // Do not narrow to u64: either side of the minimum can exceed it.
            expiry = expiry.min(number(ttl));
        }
        Ok(expiry)
    }
    pub(super) fn expiry_total(
        &self,
        total: usize,
        hash: Hash256,
        offered: &BigInt,
    ) -> Result<usize, Error> {
        let current = self.gc.get(&hash).map(|(value, _)| value);
        let next = current.map_or(offered, |n| n.min(offered));
        self.check_expiry(next)?;
        total
            .checked_sub(current.map_or(0, integer_bytes))
            .and_then(|n| n.checked_add(integer_bytes(next)))
            .filter(|n| *n <= self.limits.retained_expiry_bytes)
            .ok_or(Error::ResourceLimit)
    }
    pub(super) fn install_expiry(&mut self, key: Key, offered: BigInt) {
        if let Some((value, _)) = self.gc.get_mut(&key.hash) {
            if offered < *value {
                self.expiry_bytes -= integer_bytes(value);
                self.expiry_bytes += integer_bytes(&offered);
                *value = offered;
            }
        } else {
            self.expiry_bytes += integer_bytes(&offered);
            self.gc.insert(key.hash, (offered, key));
        }
    }
    pub fn ttl(&self, hash: Hash256) -> Result<BigInt, Error> {
        self.gc
            .get(&hash)
            .map(|(ttl, _)| ttl.clone())
            .ok_or(Error::NotFound)
    }
    pub fn expiry_size(&self, hash: Hash256) -> Result<usize, Error> {
        self.gc
            .get(&hash)
            .map(|(ttl, _)| integer_bytes(ttl))
            .ok_or(Error::NotFound)
    }
    // Existing transaction keys stay attached to their original GC record.
    pub fn shorten_ttl(&mut self, hash: Hash256, ttl: BigInt) -> Result<BigInt, Error> {
        let key = self.gc.get(&hash).ok_or(Error::NotFound)?.1.clone();
        self.expiry_total(self.expiry_bytes, hash, &ttl)?;
        self.install_expiry(key, ttl);
        self.ttl(hash)
    }
    pub fn adjust_ttl(&mut self, difference: BigInt) -> Result<(), Error> {
        self.check_expiry(&difference)?;
        if self.gc.len() > self.limits.work {
            return Err(Error::ResourceLimit);
        }
        let mut bytes = 0usize;
        let mut values = Vec::with_capacity(self.gc.len());
        // Stage bounded values before changing any metadata; failure is atomic.
        for (ttl, _) in self.gc.values() {
            let next = ttl - &difference;
            self.check_expiry(&next)?;
            bytes = bytes
                .checked_add(integer_bytes(&next))
                .filter(|n| *n <= self.limits.retained_expiry_bytes)
                .ok_or(Error::ResourceLimit)?;
            values.push(next);
        }
        for ((ttl, _), next) in self.gc.values_mut().zip(values) {
            *ttl = next;
        }
        self.expiry_bytes = bytes;
        Ok(())
    }
}
