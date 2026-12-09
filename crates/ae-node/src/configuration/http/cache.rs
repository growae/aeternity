// aehttp_cache_{etag,expires} / aec_governance, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::input::{Field, Input};
use crate::configuration::{
    Configuration,
    resolution::{Context, Error, Resolved, Strategy},
    updates::{CacheError, PublishError, Update},
};
use num_bigint::BigInt;
use serde_json::json;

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

// Projection preserves errors/values until their particular callback needs
// them. In particular, disabled caching never parses unused age settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Policy {
    input: [Input; 5],
}
impl Policy {
    pub(crate) fn resolve(resolved: &Resolved<'_>) -> Self {
        Self {
            input: std::array::from_fn(|i| {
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
        }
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
        Self {
            input: std::array::from_fn(|i| {
                if before.input[i] != after.input[i] {
                    after.input[i].clone()
                } else {
                    current.input[i].clone()
                }
            }),
        }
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
        for (i, (path, _, _, _)) in FIELDS.iter().enumerate() {
            if before.input[i] == self.input[i] {
                continue;
            }
            let value = self.input[i]
                .legacy()
                .map_err(|e| CacheError::Publication(PublishError::Resolution(e)))?;
            let mut target = &mut patch;
            for field in &path[..path.len() - 1] {
                if target.get(*field).is_none() {
                    target[*field] = json!({});
                }
                target = &mut target[*field];
            }
            target[path[path.len() - 1]] = value.clone();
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
