use super::*;

// At most 2467 decimal digits, fitting the private admin response frame.
// This is an operational control limit, never a consensus integer limit.
pub const MAX_MINER_GAS_PRICE_BYTES: usize = 1024;

#[derive(Default)]
pub(crate) struct Operational {
    pub(super) version: u64,
    pub(super) price: Option<Unsigned>,
}
impl Service {
    pub(super) fn operational(&self) -> std::sync::MutexGuard<'_, Operational> {
        // Only complete operational snapshots live here; no chain/pool state.
        self.db
            .pool_operational
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }
    pub(super) fn apply_miner_gas_price(&self, pool: &mut policy::Pool) {
        if let Some(price) = &self.operational().price {
            let mut config = pool.config().clone();
            config.minimum_miner_gas_price = price.clone();
            pool.reconfigure(config);
        }
    }
    pub fn set_minimum_miner_gas_price(&mut self, price: Unsigned) -> Result<u64, Failure> {
        if price.as_bytes().len() > MAX_MINER_GAS_PRICE_BYTES || price < 1_000_000.into() {
            return Err(policy::Error::ResourceLimit.into());
        }
        let mut current = self.operational();
        let version = current
            .version
            .checked_add(1)
            .ok_or(policy::Error::ResourceLimit)?;
        // No durable commit, reconciliation, pool membership or other policy
        // mutation. Full-policy reconfigure/recover changes only the baseline;
        // this explicit operator override retains precedence until close.
        *current = Operational {
            version,
            price: Some(price),
        };
        Ok(version)
    }
    pub(in crate::pool) fn read_miner_gas_price(
        &self,
        maximum_bytes: usize,
    ) -> Result<Unsigned, Failure> {
        let current = self.operational();
        let price = current
            .price
            .as_ref()
            .unwrap_or(&self.config.policy.minimum_miner_gas_price);
        if price.as_bytes().len() > maximum_bytes {
            return Err(policy::Error::ResourceLimit.into());
        }
        Ok(price.clone())
    }
}
