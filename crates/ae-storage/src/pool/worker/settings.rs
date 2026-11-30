use super::*;
use crate::pool::PolicySettings;
use ae_types::Unsigned;

impl Client {
    pub fn set_minimum_miner_gas_price(&self, price: Unsigned) -> Result<Ticket<u64>, Error> {
        if price.as_bytes().len() > crate::pool::MAX_MINER_GAS_PRICE_BYTES
            || price < 1_000_000.into()
        {
            return Err(Error::RequestTooLarge);
        }
        self.submit(BASE_WEIGHT + price.as_bytes().len(), move |service| {
            service.set_minimum_miner_gas_price(price)
        })
    }
    pub fn bounded_miner_gas_price(
        &self,
        maximum_bytes: usize,
    ) -> Result<Ticket<accounts::Retained<Unsigned>>, Error> {
        let bytes = BASE_WEIGHT
            .checked_add(maximum_bytes)
            .ok_or(Error::RequestTooLarge)?;
        let credits = self.shared.accounts.reserve(bytes)?;
        self.submit(BASE_WEIGHT, move |service| {
            let value = service.read_miner_gas_price(maximum_bytes)?;
            Ok(accounts::Retained { value, credits })
        })
    }
    // Share the existing retained read-reply budget with account queries;
    // replies remain charged while queued, executing and owned by the caller.
    pub fn policy_settings(
        &self,
        maximum_bytes: usize,
    ) -> Result<Ticket<accounts::Retained<PolicySettings>>, Error> {
        let bytes = BASE_WEIGHT
            .checked_add(maximum_bytes)
            .ok_or(Error::RequestTooLarge)?;
        let credits = self.shared.accounts.reserve(bytes)?;
        self.submit(BASE_WEIGHT, move |service| {
            let value = service.read_policy_settings(maximum_bytes)?;
            Ok(accounts::Retained { value, credits })
        })
    }
}
