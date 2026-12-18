// aehttp_dispatch_ext:dry_run_gas_limit, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::resolution::{Error, Resolved};
use input::{Field, Input};
use num_bigint::BigInt;
use serde_json::Value;
#[cfg(test)]
use serde_json::json;

pub(crate) mod input;

pub(crate) mod cache;
pub mod startup;

// aehttp_app:enable_internal_debug_endpoints/0. This gate is distinct from
// registering the debug route group and defaults to disabled.
pub fn internal_debug_endpoints(resolved: &Resolved<'_>) -> Result<bool, Error> {
    Input::select(resolved, Field::Debug).boolean("debug_endpoints")
}

// The scalar dry-run getter must never read reporting_utilization_override.
pub fn reporting_floor(resolved: &Resolved<'_>) -> Result<Option<ae_types::Unsigned>, Error> {
    let price = Input::select(resolved, Field::Price).positive_integer()?;
    Ok(floor(price.as_ref()))
}
fn floor(price: Option<&BigInt>) -> Option<ae_types::Unsigned> {
    price.map(|n| {
        ae_types::Unsigned::from_field_bytes(&n.to_bytes_be().1).expect("positive integer")
    })
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GasReporting {
    pub price: Option<BigInt>,
    pub utilization: u8,
}
impl GasReporting {
    pub fn resolve(resolved: &Resolved<'_>) -> Result<Self, Error> {
        let price = Input::select(resolved, Field::Price).positive_integer()?;
        Self::from_price(price, || {
            Input::select(resolved, Field::Utilization).integer()
        })
    }
    pub(crate) fn from_price<E>(
        price: Option<BigInt>,
        utilization: impl FnOnce() -> Result<Option<BigInt>, E>,
    ) -> Result<Self, E> {
        // Leaf selection is lazy; selected top-level setup expansion still
        // includes siblings, just as aeu_env:get_env does before key lookup.
        let utilization = if price.is_some() {
            utilization()?
                .filter(|n| *n >= BigInt::ZERO && *n <= BigInt::from(100))
                .and_then(|n| u8::try_from(n).ok())
                .unwrap_or(0)
        } else {
            0
        };
        Ok(Self { price, utilization })
    }
    pub fn apply(&self, summary: &mut ae_chain::gas_prices::Summary) {
        if let Some(price) = &self.price {
            summary.minimum = price.clone();
            summary.utilization = summary.utilization.clone().max(self.utilization.into());
        }
    }
    // The dry-run helper has different semantics from the observation pair.
    pub fn apply_price(&self, price: BigInt) -> BigInt {
        match &self.price {
            Some(floor) => price.max(floor.clone()),
            None => price,
        }
    }
}

#[cfg(test)]
mod tests;

pub fn external_dry_run_gas_limit(resolved: &Resolved<'_>) -> Result<Value, Error> {
    Input::select(resolved, Field::GasLimit).json()
}
