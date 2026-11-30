use super::*;

// At most 2467 decimal digits, fitting the private admin response frame.
// This is an operational control limit, never a consensus integer limit.
pub const MAX_MINER_GAS_PRICE_BYTES: usize = 1024;

#[derive(Default)]
pub(crate) struct Operational {
    pub(super) version: u64,
    pub(in crate::pool) price: Option<Unsigned>,
    pub(in crate::pool) source: Option<Arc<dyn crate::pool::ConfigurationSource>>,
}
impl Service {
    pub(super) fn operational(&self) -> std::sync::MutexGuard<'_, Operational> {
        // Only complete operational snapshots live here; no chain/pool state.
        self.db
            .pool_operational
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }
    pub fn set_minimum_miner_gas_price(&mut self, price: Unsigned) -> Result<u64, Failure> {
        if price.as_bytes().len() > MAX_MINER_GAS_PRICE_BYTES || price < 1_000_000.into() {
            return Err(policy::Error::ResourceLimit.into());
        }
        if let Some(source) = self.db.pool_configuration() {
            return source
                .set_miner_gas_price(price)
                .map_err(Failure::Configuration);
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
            source: None,
        };
        Ok(version)
    }
    pub(in crate::pool) fn read_miner_gas_price(
        &self,
        maximum_bytes: usize,
    ) -> Result<Unsigned, Failure> {
        let source = self.db.pool_configuration();
        let policy = source
            .map(|s| s.read())
            .transpose()
            .map_err(Failure::Configuration)?;
        let current = self.operational();
        let price = current.price.as_ref().unwrap_or(
            &policy
                .as_deref()
                .unwrap_or(&self.config.policy)
                .minimum_miner_gas_price,
        );
        if price.as_bytes().len() > maximum_bytes {
            return Err(policy::Error::ResourceLimit.into());
        }
        Ok(price.clone())
    }
}
