// aehttp_cache_{etag,expires} / aec_governance, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::input::{Field, Input, Selected};
use crate::configuration::{
    Configuration,
    resolution::{Context, Error, Resolved, Strategy},
    updates::{CacheError, PublishError, Update},
};
use num_bigint::BigInt;
use serde_json::json;
use std::sync::Arc;

const FIELDS: [(&[&str], &str, &[&str], u64); 5] = [
    (
        &["http", "cache", "enabled"],
        "aehttp",
        &["cache", "enabled"],
        0,
    ),
    (
        &["http", "cache", "aged_blocks_time"],
        "aehttp",
        &["cache", "aged_blocks_time"],
        86_400,
    ),
    (
        &["http", "cache", "aged_blocks_cache_time"],
        "aehttp",
        &["cache", "aged_blocks_cache_time"],
        86_400,
    ),
    (
        &["mining", "expected_mine_rate"],
        "aecore",
        &["expected_mine_rate"],
        180_000,
    ),
    (
        &["mining", "micro_block_cycle"],
        "aecore",
        &["micro_block_cycle"],
        3_000,
    ),
];

const GAS_FIELDS: [Field; 3] = [Field::Price, Field::Utilization, Field::GasLimit];

// Retain the HTTP callbacks' raw inputs for per-field reload and rollback.
// The recent-price response is independent of the cache-header enable flag.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Policy {
    input: [Input; 5],
    gas: [Input; GAS_FIELDS.len()],
    price: Result<Option<BigInt>, Error>,
    settings_limit: Result<Arc<Selected>, Error>,
}
impl std::fmt::Debug for Policy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HttpPolicy { .. }")
    }
}
impl Policy {
    fn new(input: [Input; 5], gas: [Input; GAS_FIELDS.len()]) -> Self {
        // Neither the external limit nor utilization is needed to report a price.
        let price = gas[0].positive_integer();
        // Store the metadata result, including any lookup failure, so settings
        // requests never expand application terms on the async listener.
        let settings_limit = gas[2].selected().map(Arc::new);
        Self {
            input,
            gas,
            price,
            settings_limit,
        }
    }
    pub(crate) fn gas_price(&self) -> Result<Option<&BigInt>, Error> {
        self.price
            .as_ref()
            .map(Option::as_ref)
            .map_err(Clone::clone)
    }
    pub(crate) fn reporting_floor(&self) -> Result<Option<ae_types::Unsigned>, Error> {
        Ok(super::floor(self.gas_price()?))
    }
    pub(crate) fn utilization(&self) -> Result<Option<BigInt>, Error> {
        self.gas[1].integer()
    }
    // Public admission compares the native term. Only node settings need JSON.
    pub(crate) fn dry_run_gas_limit(&self) -> &Input {
        &self.gas[2]
    }
    pub(crate) fn node_settings_limit(&self) -> Result<Arc<Selected>, Error> {
        self.settings_limit.clone()
    }
    pub(crate) fn resolve(resolved: &Resolved<'_>) -> Self {
        Self::new(
            std::array::from_fn(|i| {
                if i < 3 {
                    return Input::select(
                        resolved,
                        [Field::CacheEnabled, Field::CacheAge, Field::CacheTime][i],
                    );
                }
                if i == 3 {
                    return Input::MineRate(crate::configuration::chain::mine_rate::Input::select(
                        resolved,
                    ));
                }
                let (path, app, application_path, fallback) = FIELDS[i];
                let default = if i == 0 {
                    json!(false)
                } else {
                    json!(fallback)
                };
                Input::Legacy(
                    resolved
                        .find(
                            path,
                            &[
                                Strategy::User,
                                Strategy::ApplicationPath {
                                    app,
                                    path: application_path,
                                },
                                Strategy::Value(&default),
                            ],
                        )
                        .and_then(|v| v.ok_or(Error::Field("http_cache"))),
                )
            }),
            GAS_FIELDS.map(|field| Input::select(resolved, field)),
        )
    }
    pub(crate) fn enabled(&self) -> Result<bool, Error> {
        self.input[0].boolean("http_cache_enabled")
    }
    fn integer(&self, i: usize) -> Result<BigInt, Error> {
        self.input[i].required_integer("http_cache_integer")
    }
    pub(crate) fn is_aged(&self, seconds: &BigInt) -> Result<bool, Error> {
        self.input[1].older_than(seconds)
    }
    #[cfg(test)]
    pub(crate) fn aged_time(&self) -> Result<BigInt, Error> {
        self.integer(1)
    }
    pub(crate) fn aged_cache_time(&self) -> Result<BigInt, Error> {
        self.integer(2)
    }
    pub(crate) fn rate(&self, micro: bool) -> Result<BigInt, Error> {
        Ok(self.integer(if micro { 4 } else { 3 })? / 1000)
    }
    pub(crate) fn file_changes(before: &Self, after: &Self, current: &Self) -> Self {
        fn choose<const N: usize>(
            before: &[Input; N],
            after: &[Input; N],
            current: &[Input; N],
        ) -> [Input; N] {
            std::array::from_fn(|i| {
                if before[i] != after[i] {
                    after[i].clone()
                } else {
                    current[i].clone()
                }
            })
        }
        Self::new(
            choose(&before.input, &after.input, &current.input),
            choose(&before.gas, &after.gas, &current.gas),
        )
    }
    fn fields(&self) -> impl Iterator<Item = (&'static [&'static str], &Input)> {
        FIELDS
            .into_iter()
            .map(|field| field.0)
            .zip(&self.input)
            .chain(GAS_FIELDS.map(Field::path).into_iter().zip(&self.gas))
    }
    pub(crate) fn reflect(
        &self,
        configuration: Configuration,
        context: &Context,
    ) -> Result<Configuration, CacheError> {
        let resolved = configuration
            .resolve(context)
            .map_err(|e| CacheError::Publication(PublishError::Resolution(e)))?;
        let before = Self::resolve(&resolved);
        let mut patch = json!({});
        let mut changed = false;
        for ((path, input), (_, prior)) in self.fields().zip(before.fields()) {
            if prior == input {
                continue;
            }
            let value = input
                .legacy()
                .map_err(|e| CacheError::Publication(PublishError::Resolution(e)))?;
            let mut target = &mut patch;
            for field in &path[..path.len() - 1] {
                if target.get(*field).is_none() {
                    target[*field] = json!({});
                }
                target = &mut target[*field];
            }
            // An absent application price disables reporting. The user
            // schema spells that value as zero, never null.
            target[path[path.len() - 1]] = if path == Field::Price.path() && value.is_null() {
                json!(0)
            } else {
                value.clone()
            };
            changed = true;
        }
        if !changed {
            return Ok(configuration);
        }
        let patch = Configuration::from_value(patch).map_err(CacheError::Configuration)?;
        configuration
            .update(patch, false)
            .map(Update::into_configuration)
            .map_err(CacheError::Configuration)
    }
}

#[cfg(test)]
mod tests;
